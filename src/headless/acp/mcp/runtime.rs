//! Stdio belongs to the running prompt. Keep process handles outside the
//! executor so teardown does not depend on when a runner drops its last Arc.
use super::super::{Endpoint, Error, Prompt};
use super::{denied, Grant};
use actix_web::web;
use bamboo_agent_core::{
    tools::input_guard::{check_parsed_tool_input, check_raw_tool_input},
    ToolCall, ToolError, ToolExecutionContext, ToolExecutor, ToolMutability, ToolOutcome,
    ToolResult, ToolSchema,
};
use bamboo_mcp::McpProtocolClient;
use bamboo_server::{app_state::AppState, tools::ToolSurface};
use bamboo_tools::{local_task_resources::LocalTaskChild, LocalTaskResources};
use std::{collections::BTreeMap, process::Stdio, sync::Arc, time::Duration};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

struct Binding {
    client: Arc<McpProtocolClient>,
    grant: Arc<Grant>,
    name: String,
    schema: ToolSchema,
}

struct Tools {
    state: web::Data<AppState>,
    project: Option<bamboo_domain::ProjectId>,
    stop: CancellationToken,
    bindings: BTreeMap<String, Binding>,
}

pub(in crate::headless) struct Turn {
    grants: super::Policy,
    state: web::Data<AppState>,
    project: Option<bamboo_domain::ProjectId>,
    resources: LocalTaskResources,
    children: Vec<LocalTaskChild>,
    stop: CancellationToken,
}

impl Turn {
    pub(in crate::headless::acp) fn new(endpoint: &Endpoint, prompt: &Prompt) -> Self {
        Self {
            grants: prompt.workspace.mcp.clone(),
            state: endpoint.state.clone(),
            project: endpoint.args.project_id.clone(),
            resources: LocalTaskResources::new(
                prompt.session.0.to_string(),
                prompt.turn_id.to_string(),
                chrono::Utc::now(),
            ),
            children: Vec::new(),
            stop: prompt.cancellation.child_token(),
        }
    }

    pub(in crate::headless) async fn start(
        &mut self,
        deadline: Option<bamboo_engine::config::RunDeadline>,
    ) -> Result<Arc<dyn ToolExecutor>, Error> {
        let grants = &self.grants;
        let mut tools = Tools {
            state: self.state.clone(),
            project: self.project.clone(),
            stop: self.stop.clone(),
            bindings: BTreeMap::new(),
        };
        let stop = self.stop.clone();
        let open = async {
            if !grants
                .iter()
                .all(|g| g.current(&tools.state, tools.project.as_ref()))
            {
                return Err(denied());
            }
            for grant in grants {
                if stop.is_cancelled() || !grant.current(&tools.state, tools.project.as_ref()) {
                    return Err(denied());
                }
                let mut command = Command::new(&grant.executable);
                command
                    .args(&grant.args)
                    .current_dir(grant.root.path())
                    .env_clear()
                    .envs(&grant.env)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::null());
                // Register before execution. On Windows the suspended child
                // joins a kill-on-close Job Object before it can spawn workers.
                let mut child = self
                    .resources
                    .scope(async { LocalTaskChild::spawn(&mut command) })
                    .await
                    .map_err(|_| startup())?;
                let streams = (
                    child.take_stdout().ok_or_else(startup)?,
                    child.take_stdin().ok_or_else(startup)?,
                );
                self.children.push(child);
                let client = Arc::new(McpProtocolClient::new(streams));
                let info = client.initialize(5000).await.map_err(|_| startup())?;
                if info.server_info.is_none_or(|s| s.name != grant.name) {
                    return Err(startup());
                }
                let listed = client.list_tools(5000).await.map_err(|_| startup())?;
                for name in &grant.tools {
                    let mut matches = listed.iter().filter(|t| &t.name == name);
                    let tool = matches.next().ok_or_else(startup)?;
                    if matches.next().is_some() {
                        return Err(startup());
                    }
                    let alias = grant.alias(name);
                    let schema =
                        ToolSchema::function(&alias, &tool.description, tool.parameters.clone());
                    if tools
                        .bindings
                        .insert(
                            alias,
                            Binding {
                                grant: grant.clone(),
                                name: name.clone(),
                                client: client.clone(),
                                schema,
                            },
                        )
                        .is_some()
                    {
                        return Err(denied());
                    }
                }
            }
            Ok(())
        };
        let limit = Duration::from_secs(15);
        let budget = deadline.map_or(limit, |d| d.remaining().min(limit));
        if budget.is_zero() {
            return Err(startup());
        }
        tokio::select! {
            biased;
            _=stop.cancelled()=>return Err(startup()),
            result=tokio::time::timeout(budget,open)=>result.map_err(|_|startup())??,
        }
        Ok(Arc::new(tools))
    }

    fn terminate(&mut self) {
        self.stop.cancel();
        // Dropping each handle signals its owned supervisor, including when
        // the ACP connection disappears during the handshake.
        self.children.clear();
    }

    pub(in crate::headless::acp) async fn close(&mut self) -> bool {
        self.terminate();
        // A clean receipt requires all owned process trees to drain.
        matches!(
            tokio::time::timeout(Duration::from_secs(12), self.resources.close_and_drain()).await,
            Ok(Ok(_))
        )
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        self.terminate();
    }
}

fn startup() -> Error {
    super::invalid("Check the approved MCP process, handshake identity and required tool names")
}

#[async_trait::async_trait]
impl ToolExecutor for Tools {
    fn list_tools(&self) -> Vec<ToolSchema> {
        self.bindings.values().map(|b| b.schema.clone()).collect()
    }
    fn owns_exact_tool(&self, name: &str) -> bool {
        self.bindings.contains_key(name)
    }
    fn tool_mutability(&self, _: &str) -> ToolMutability {
        ToolMutability::Mutating
    }
    fn tool_concurrency_safe(&self, _: &str) -> bool {
        false
    }

    async fn execute(&self, _: &ToolCall) -> Result<ToolResult, ToolError> {
        Err(ToolError::execution("ACP prompt context required"))
    }

    async fn execute_with_context_outcome(
        &self,
        call: &ToolCall,
        ctx: ToolExecutionContext<'_>,
    ) -> Result<ToolOutcome, ToolError> {
        let unavailable = || ToolError::execution("ACP MCP tool unavailable in this prompt");
        let alias = &call.function.name;
        let binding = self.bindings.get(alias).ok_or_else(unavailable)?;
        let current = || {
            !self.stop.is_cancelled() && binding.grant.current(&self.state, self.project.as_ref())
        };
        if ctx.plan_read_only
            || ctx.session_id.is_none()
            || ctx.session_id != ctx.root_session_id
            || !current()
        {
            return Err(unavailable());
        }
        check_raw_tool_input(alias, &call.function.arguments)?;
        let args = ctx.arguments_for(call);
        check_parsed_tool_input(alias, &args)?;
        if !args.is_object() {
            return Err(ToolError::invalid_arguments(
                "Expected an MCP argument object",
            ));
        }
        let gate = self.state.tool_factory.get(ToolSurface::Root);
        if let Some(outcome) = gate
            .check_permissions_for_resolved(call, alias, &args, &ctx)
            .await?
        {
            return Ok(outcome);
        }
        if !current() {
            return Err(unavailable());
        }
        let reply = tokio::select! {
            biased;
            _=self.stop.cancelled()=>return Err(unavailable()),
            result=binding.client.call_tool(&binding.name,args.into_owned(),30000)=>result.map_err(|_|unavailable())?,
        };
        Ok(ToolOutcome::Completed(
            bamboo_mcp::McpToolExecutor::tool_result(&reply),
        ))
    }
}
