//! Scope an execution request to this activation's Host and tool ceiling.
use super::*;
use bamboo_engine::ExecuteRequestBuilder;

impl BambooRuntimeExecutor {
    pub(super) async fn configure_request(
        &self,
        mut builder: ExecuteRequestBuilder,
        session: &mut Session,
        run: &RunSpec,
        remote: bool,
        reasoning_effort: Option<bamboo_domain::ReasoningEffort>,
        tree_host: Option<HostBridge>,
    ) -> Result<ExecuteRequestBuilder, String> {
        let logical_identity = &run.logical_session;
        let ticket_file_tools = if let Some(plan) =
            bamboo_engine::ticket_worker_plan::remote::RemoteWorkerPlan::from_run(
                run,
                tree_host.clone(),
            )
            .await
            .map_err(|error| error.to_string())?
        {
            let ceiling = self
                .native_tool_ceiling
                .as_ref()
                .filter(|c| {
                    c.tools.iter().any(|t| t == "Task")
                        && c.tools
                            .iter()
                            .all(|t| matches!(t.as_str(), "Task" | "Read" | "Write"))
                })
                .ok_or("Ticket native route requires bounded Task/Read/Write ceiling")?;
            let tools = bamboo_engine::ticket_worker_plan::files::RemoteFileExecutor::new(
                self.run_tools
                    .clone()
                    .unwrap_or_else(|| self.agent.default_tools().clone()),
                tree_host.clone().expect("verified bridge"),
                session.id.clone(),
                &ceiling.tools,
            )
            .map_err(|error| error.to_string())?;
            builder = builder.ticket_worker_plan(Arc::new(plan));
            Some(Arc::new(tools))
        } else {
            None
        };
        if self.native_tool_ceiling.is_some() {
            // The runtime requires a manager; explicit empty selection prevents
            // workspace auto-selection or a retained workflow expanding this Run.
            builder = builder.selected_skill_ids(Vec::new());
            session.metadata.insert(
                bamboo_engine::session_app::child_session::named_profile::NATIVE_LEAF_ROLE_HINT
                    .into(),
                self.provisioned_role.clone(),
            );
        }
        if let Some(model) = self.model.clone() {
            builder = builder.model(model);
        }
        if let Some(effort) = reasoning_effort {
            builder = builder.reasoning_effort(effort);
        }
        if let Some(disabled) = self.disabled_tools.clone() {
            builder = builder.disabled_tools(disabled);
        }

        // The canonical Host decides whether this Child has live descendants.
        let mut run_tools = self.run_tools.clone();
        if let (Some(tools), Some(sub_agent), Some(host), Some(identity)) = (
            run_tools.as_ref(),
            self.run_sub_agent.as_ref(),
            tree_host.as_ref(),
            logical_identity.as_ref(),
        ) {
            let scoped = sub_agent
                .clone()
                .with_owned_tree_host(
                    host.clone(),
                    identity.session_id.clone(),
                    run.forwarded_idle_drafts,
                )
                .with_forwarded_parent_work(run.forwarded_parent_work);

            run_tools = Some(Arc::new(bamboo_server::tools::OverlayToolExecutor::new(
                tools.clone(),
                Arc::new(scoped),
            )));
        }
        if run.session_peer_discovery
            && remote
            && !self.read_only_child
            && self.native_tool_ceiling.is_none()
        {
            if let (Some(host), Some(identity)) = (&tree_host, logical_identity) {
                let tool =
                    bamboo_server::server_tools::session_message::RemoteSessionMessageTool::new(
                        host.clone(),
                        identity.session_id.clone(),
                        run.session_peer_send,
                    );
                let base = run_tools
                    .take()
                    .unwrap_or_else(|| self.agent.default_tools().clone());
                run_tools = Some(
            bamboo_server::server_tools::framework_session_tools::assemble_remote_session_message(
                base,
                Arc::new(tool),
            ),
        );
            }
        }
        if let Some(tools) = run_tools {
            builder = builder.tools(tools);
        }
        if self.run_sub_agent.is_some() && tree_host.is_some() && logical_identity.is_some() {
            // The worker store holds execution replicas for siblings and
            // descendants. Only the Host's canonical Child index may decide
            // whether this logical Child has an unfinished descendant.
            session
                .metadata
                .insert("runtime.canonical_subagent_host".into(), "true".into());
        }
        if let Some(tools) = ticket_file_tools {
            builder = builder.tools(tools);
        }

        Ok(builder)
    }

    pub(super) async fn refresh_tools(&self, cancel: &CancellationToken) {
        // Refresh once per activation, before the SDK enumerates tools.
        // Builtins remain available when the host has not started discovery.
        if let Some(proxy) = &self.mcp_proxy {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {}
                result = proxy.refresh_manifest() => {
                    if let Err(error) = result {
                        tracing::warn!(%error, "MCP discovery unavailable for this worker turn");
                    }
                }
            }
        }
    }
}
