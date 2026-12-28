//! Tool assembly functions for building the layered tool surface.
//!
//! These functions compose the tool executor chain:
//! ```text
//! base_tools (builtin + MCP + memory + scoped session messaging + skills + context controls
//!             + Host-routed session_history + current history + live coordination + fresh Root spawn)
//!   └─> root_tools (base + SubAgent + scheduler + Supervisor controls)
//! ```

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use tokio::sync::{broadcast, RwLock};

use bamboo_agent_core::storage::Storage;
use bamboo_agent_core::tools::ToolExecutor;
use bamboo_agent_core::AgentEvent;
use bamboo_llm::Config;
use bamboo_mcp::manager::McpServerManager;
use bamboo_plugin_protocol::ToolEventPublisher;
use bamboo_server_tools::framework_session_tools::{
    assemble_framework_session_tools_with_tickets, FrameworkMessagingTools,
};
use bamboo_skills::SkillManager;
use bamboo_storage::LockedSessionStore;
use bamboo_storage::SessionStoreV2;

use super::init::PermissionChecker;
use super::watchers::SessionWatchers;
use super::{AgentRunner, ScheduleManager, ScheduleStore, SpawnScheduler};

#[allow(clippy::too_many_arguments)]
pub(super) fn build_base_tools(
    config: Arc<RwLock<Config>>,
    permission_checker: Arc<PermissionChecker>,
    mcp_manager: Arc<McpServerManager>,
    skill_manager: Arc<SkillManager>,
    session_repo: bamboo_engine::SessionRepository,
    session_store: Arc<SessionStoreV2>,
    storage: Arc<dyn Storage>,
    app_data_dir: PathBuf,
    notification_service: Arc<bamboo_notification::NotificationService>,
    session_event_senders: Arc<RwLock<HashMap<String, broadcast::Sender<AgentEvent>>>>,
    session_watchers: Arc<SessionWatchers>,
    ledger_schedule_bridge: Arc<crate::schedule_app::LateBoundLedgerBridge>,
    project_store: Arc<bamboo_projects::ProjectStore>,
    account_sink: Arc<bamboo_engine::events::AccountEventSink>,
    workspace_resolver: bamboo_agent_core::workspace_state::WorkspaceResolver,
    tool_event_publisher: Arc<dyn ToolEventPublisher>,
    memory_store: bamboo_memory::memory_store::MemoryStore,
    session_messenger: Arc<bamboo_engine::SessionMessenger>,
    agent_runners: Arc<RwLock<HashMap<String, AgentRunner>>>,
    session_activation_router: Arc<bamboo_engine::SessionActivationRouter>,
    root_creator: Option<
        Arc<dyn bamboo_server_tools::session_control::root_creation::SessionRootCreatePort>,
    >,
    tickets: bamboo_engine::ticket_runtime::links::TicketSource,
    diagnostics: Arc<crate::tools::diagnostics::DiagnosticsSource>,
    workspace_scope_guard: Arc<dyn bamboo_server_tools::project_tools::WorkspaceScopeGuard>,
    workspace_handoff_hook: Arc<dyn bamboo_server_tools::project_tools::WorkspaceHandoffHook>,
    discussions: crate::discussions::Discussions,
) -> (
    Arc<dyn ToolExecutor>,
    Arc<dyn bamboo_engine::external_agents::runtime::NativeToolCeilingSource>,
) {
    let ceiling_config = config.clone();
    let ceiling_projects = project_store.clone();
    // Initialize built-in tools with permission checks.
    // If no permission config has been persisted yet, keep checks disabled for backward
    // compatibility and opt-in behavior.
    let builtin_executor = Arc::new(
        bamboo_tools::BuiltinToolExecutor::new_with_config_and_permissions(
            config.clone(),
            permission_checker.clone(),
        )
        .with_tool_event_publisher(tool_event_publisher),
    );
    let builtin_tools: Arc<dyn ToolExecutor> = builtin_executor.clone();

    // Create composite tool executor (builtin + MCP)
    let mcp_tools = Arc::new(bamboo_mcp::executor::McpToolExecutor::new(
        mcp_manager.clone(),
        mcp_manager.tool_index(),
    ));

    let base: Arc<dyn ToolExecutor> = Arc::new(bamboo_mcp::executor::CompositeToolExecutor::new(
        builtin_tools,
        mcp_tools,
    ));

    // Replace the framework Workspace tool with the Project-aware server
    // overlay and expose the explicit Project registry tool. Overlay dispatch
    // still delegates permission decisions to the built-in executor.
    let workspace_tool = Arc::new(
        crate::tools::ProjectWorkspaceTool::new_with_workspace_resolver(
            session_repo.clone(),
            project_store.clone(),
            workspace_resolver.clone(),
        )
        .with_scope_guard(workspace_scope_guard)
        .with_handoff_hook(workspace_handoff_hook),
    );
    let with_workspace: Arc<dyn ToolExecutor> =
        Arc::new(crate::tools::OverlayToolExecutor::new(base, workspace_tool));
    let ledger_store = account_sink.ledger_store(app_data_dir.clone());
    let project_tool = Arc::new(
        crate::tools::ProjectTool::new_with_workspace_resolver(
            session_repo.clone(),
            project_store.clone(),
            workspace_resolver,
        )
        .with_account_sink(account_sink),
    );
    let with_project: Arc<dyn ToolExecutor> = Arc::new(crate::tools::OverlayToolExecutor::new(
        with_workspace,
        project_tool,
    ));

    let memory_tool = Arc::new(
        crate::tools::MemoryTool::with_store(session_repo.clone(), memory_store)
            .with_project_store(project_store.clone()),
    );
    let with_memory: Arc<dyn ToolExecutor> = Arc::new(crate::tools::OverlayToolExecutor::new(
        with_project,
        memory_tool,
    ));
    // One logical-session delivery plane serves Root, Child, nested Child and
    // scheduled/headless executions through their shared Base tool surface.
    let scoped_sender = Arc::new(
        bamboo_server_tools::scoped_session_messaging::CanonicalSessionSendAdapter::new(
            storage.clone(),
            session_messenger.clone(),
        ),
    );
    let session_message_tool = Arc::new(
        bamboo_server_tools::SessionMessageTool::new(session_messenger.clone())
            .with_scoped_sender(scoped_sender),
    );
    let coordination_tool = Arc::new(
        bamboo_server_tools::session_coordination::SessionCoordinationTool::new(
            Arc::new(
                super::running_session_directory::ProjectRunningSessionDirectory {
                    storage: storage.clone(),
                    messenger: session_messenger.clone(),
                    router: session_activation_router,
                    runners: agent_runners,
                },
            ),
            storage.clone(),
            session_messenger,
        ),
    );
    // The shared factory installs this exact typed instance once, after the
    // other Base overlays. A second message overlay would nest its single
    // native permission-evaluation scope and consume/obscure the receipt.

    // `ledger` sits in the base layer (not root-only) so headless reminder
    // sessions fired by the schedule manager can read and transition the very
    // record that woke them. The schedule bridge is late-bound: the scheduler
    // is built after the tool chain, and the builder binds it once it's up.
    let ledger_tool = Arc::new(
        crate::tools::LedgerTool::with_store(session_repo.clone(), ledger_store)
            .with_schedule_bridge(ledger_schedule_bridge)
            .with_project_store(project_store.clone()),
    );
    let with_ledger: Arc<dyn ToolExecutor> = Arc::new(crate::tools::OverlayToolExecutor::new(
        with_memory,
        ledger_tool.clone(),
    ));
    let with_ledger: Arc<dyn ToolExecutor> = Arc::new(crate::tools::OverlayToolExecutor::new(
        with_ledger,
        Arc::new(bamboo_server_tools::ledger::PersonalLedgerTool(ledger_tool)),
    ));

    let with_skills = crate::tools::assemble_legacy_skill_tools(
        with_ledger.clone(),
        skill_manager,
        config.clone(),
        session_repo,
        Some(project_store),
        Some(crate::tools::LegacySkillContextRegistry {
            tools: with_ledger,
            permission_config: permission_checker.permission_config(),
        }),
    );

    // compact_context is available to all sessions for manual compression.
    let compact_tool = Arc::new(crate::tools::CompactContextTool);
    let with_compact: Arc<dyn ToolExecutor> = Arc::new(crate::tools::OverlayToolExecutor::new(
        with_skills,
        compact_tool,
    ));

    // archive_context is a distinct summary-free retrieval-window control.
    let archive_tool = Arc::new(crate::tools::ArchiveContextTool);
    let with_context_controls: Arc<dyn ToolExecutor> = Arc::new(
        crate::tools::OverlayToolExecutor::new(with_compact, archive_tool),
    );

    // notify is available to all sessions (including headless/scheduled runs
    // with no live subscriber — that's the whole point of proactively
    // alerting the owner) for proactively surfacing something outside the
    // chat transcript.
    let notify_dispatcher = Arc::new(crate::tools::ServerNotificationDispatcher::new(
        notification_service,
        session_event_senders,
        session_watchers,
        config.clone(),
    ));
    let notify_tool = Arc::new(crate::tools::NotifyTool::new(notify_dispatcher));
    let with_notify: Arc<dyn ToolExecutor> = Arc::new(crate::tools::OverlayToolExecutor::new(
        with_context_controls,
        notify_tool,
    ));

    let base: Arc<dyn ToolExecutor> = Arc::new(crate::tools::OverlayToolExecutor::new(
        with_notify,
        Arc::new(crate::tools::diagnostics::BambooDiagnosticsTool::new(
            diagnostics,
        )),
    ));
    // One real assembly serves Agent defaults, schedules and the Base supplied
    // to Child execution. LocalChildTools still applies its own immutable
    // native ceiling; registration here does not widen that separate boundary.
    let base = assemble_framework_session_tools_with_tickets(
        base,
        builtin_executor.clone(),
        session_store,
        storage,
        config,
        root_creator,
        FrameworkMessagingTools {
            message: Some(session_message_tool),
            coordination: Some(coordination_tool),
        },
        tickets,
    );
    let base: Arc<dyn ToolExecutor> = Arc::new(crate::tools::OverlayToolExecutor::new(
        base,
        Arc::new(crate::discussions::DiscussionTool(discussions)),
    ));
    let ceiling = Arc::new(HostNativeToolCeiling {
        builtin: builtin_executor.clone(),
        base: base.clone(),
        config: ceiling_config,
        projects: ceiling_projects,
    });
    (base, ceiling)
}

/// Keep the actual instances and complete resolver assembled above. No Root
/// role filter, catalog reconstruction, or client-supplied list is authority.
struct HostNativeToolCeiling {
    builtin: Arc<bamboo_tools::BuiltinToolExecutor>,
    base: Arc<dyn ToolExecutor>,
    config: Arc<RwLock<Config>>,
    projects: Arc<bamboo_projects::ProjectStore>,
}

impl HostNativeToolCeiling {
    fn native_owner(&self, name: &str) -> bool {
        self.base.exact_tool_owner(name).is_some_and(|owner| {
            std::ptr::addr_eq(owner, self.builtin.as_ref() as &dyn ToolExecutor)
        }) && self.builtin.eligible_native_tool(name)
    }

    fn resolve_disabled(&self, reference: &str) -> Vec<String> {
        let resolved = bamboo_domain::resolve_disabled_tool_reference_name(reference, |name| {
            self.base.owns_exact_tool(name)
        })
        .or_else(|| {
            if self.native_owner("exec_command") || self.native_owner("write_stdin") {
                return bamboo_domain::tool_names::retired_default_shell_policy_name(reference);
            }
            None
        });
        let Some(name) = resolved else {
            return Vec::new();
        };
        let mut names = vec![name.clone()];
        if name == "Bash" {
            names.push("write_stdin".into());
        }
        names.extend(bamboo_domain::legacy_shell_replacements(&name).map(str::to_owned));
        names
    }
}

#[async_trait::async_trait]
impl bamboo_engine::external_agents::runtime::NativeToolCeilingSource for HostNativeToolCeiling {
    async fn observe(&self, session: &bamboo_domain::Session) -> Result<Vec<String>, String> {
        let invalid = || "native_tool_ceiling_project_unavailable".to_string();
        let typed = session
            .runtime_metadata
            .as_ref()
            .and_then(|meta| meta.project_id.as_deref());
        let legacy = session.metadata.get("project_id").map(String::as_str);
        let parse = |raw: &str| bamboo_domain::ProjectId::parse(raw.trim()).map_err(|_| invalid());
        let typed = typed.map(parse).transpose()?;
        let legacy = legacy.map(parse).transpose()?;
        if typed.is_some() && legacy.is_some() && typed != legacy {
            return Err(invalid());
        }
        if let Some(project_id) = typed.or(legacy) {
            let projects = self.projects.clone();
            tokio::task::spawn_blocking(move || {
                let manifest = projects
                    .get(&project_id)
                    .map_err(|_| "native_tool_ceiling_project_unavailable".to_string())?;
                if manifest.id != project_id
                    || manifest.status != bamboo_domain::ProjectStatus::Active
                {
                    return Err("native_tool_ceiling_project_unavailable".to_string());
                }
                Ok(())
            })
            .await
            .map_err(|_| invalid())??;
        }
        let disabled = self.config.read().await.disabled_tool_references();
        let disabled: std::collections::BTreeSet<_> = disabled
            .iter()
            .flat_map(|reference| self.resolve_disabled(reference))
            .collect();
        let profile =
            bamboo_engine::session_app::child_session::named_profile::named_profile_tool_names(
                session,
            )
            .map_err(|_| "named_profile_binding_invalid".to_string())?;
        // The extended wire supports ViewImage for profiles that declare it.
        // The default native ceiling retains its existing tools.
        let grants_view_image = profile
            .as_ref()
            .is_some_and(|tools| tools.iter().any(|tool| tool == "ViewImage"));
        let candidates = bamboo_subagent::proto::NativeToolCeiling::NAMES
            .into_iter()
            .filter(|name| *name != "ViewImage" || grants_view_image);
        for name in candidates.clone() {
            if self.base.owns_exact_tool(name) && self.base.exact_tool_owner(name).is_none() {
                return Err("native_tool_ceiling_owner_unknown".into());
            }
        }
        let child_denied: std::collections::BTreeSet<_> = session
            .metadata
            .get("disabled_tools")
            .map(|raw| {
                serde_json::from_str::<Vec<String>>(raw)
                    .map_err(|_| "named_profile_parent_tools_invalid".to_string())
            })
            .transpose()?
            .unwrap_or_default()
            .iter()
            .flat_map(|name| self.resolve_disabled(name))
            .collect();
        let ticket_child = session
            .metadata
            .contains_key(bamboo_engine::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY);
        let ticket_packet = session
            .metadata
            .get("ticket.work_contract_ref.v1")
            .and_then(|raw| {
                serde_json::from_str::<
                        bamboo_engine::ticket_worker_plan::tickets::WorkContextPacket,
                    >(raw)
                    .ok()
            });
        Ok(candidates
            .filter(|&name| {
                if (!ticket_child && name == "Task")
                    || (ticket_child
                        && name != "Task"
                        && (!matches!(name, "Read" | "Write")
                            || ticket_packet.as_ref().is_none_or(|packet| {
                                packet.workspace.is_none()
                                    || !packet.contract.allowed_tools.contains(name)
                            })))
                {
                    return false;
                }
                self.native_owner(name)
                    && !disabled.contains(name)
                    && !child_denied.contains(name)
                    && profile
                        .as_ref()
                        .is_none_or(|tools| tools.iter().any(|tool| tool == name))
            })
            .map(str::to_owned)
            .collect())
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn build_root_tools(
    base_tools: Arc<dyn ToolExecutor>,
    schedule_store: Arc<ScheduleStore>,
    schedule_manager: Arc<ScheduleManager>,
    session_store: Arc<SessionStoreV2>,
    storage: Arc<dyn Storage>,
    persistence: Arc<LockedSessionStore>,
    session_messenger: Arc<bamboo_engine::SessionMessenger>,
    root_creator: Arc<
        dyn bamboo_server_tools::session_control::root_creation::SupervisedRootCreatePort,
    >,
    root_run: Arc<dyn bamboo_server_tools::session_control::root_run::SupervisedRootRunPort>,
    spawn_scheduler: Arc<SpawnScheduler>,
    sessions: bamboo_engine::SessionCache,
    agent_runners: Arc<RwLock<HashMap<String, AgentRunner>>>,
    session_event_senders: Arc<
        RwLock<HashMap<String, broadcast::Sender<bamboo_agent_core::AgentEvent>>>,
    >,
    subagent_model_resolver: crate::tools::OptionalSubagentModelResolver,
    config: Arc<RwLock<Config>>,
    provider_registry: Arc<bamboo_llm::ProviderRegistry>,
    broker: Option<bamboo_config::BrokerClientConfig>,
    fabric_deployer: Arc<bamboo_server_tools::FabricDeployer>,
    project_store: Arc<bamboo_projects::ProjectStore>,
    workspace_resolver: bamboo_agent_core::workspace_state::WorkspaceResolver,
    browser: Arc<crate::browser::BrowserManager>,
    parent_request_replies: Arc<dyn bamboo_server_tools::ParentRequestReplyPort>,
) -> (
    Arc<dyn ToolExecutor>,
    Arc<dyn bamboo_agent_core::tools::Tool>,
) {
    // Shared adapter for the unified child session tool.
    let adapter = Arc::new(crate::tools::ChildSessionAdapter {
        browser: Some(browser),
        session_store: session_store.clone(),
        storage: storage.clone(),
        persistence: persistence.clone(),
        session_messenger: Some(session_messenger.clone()),
        scheduler: crate::tools::child_session_adapter::SchedulerBinding::Host(Arc::downgrade(
            &spawn_scheduler,
        )),
        sessions_cache: sessions,
        agent_runners: agent_runners.clone(),
        session_event_senders,
        subagent_model_resolver,
        config: config.clone(),
        project_store: Some(project_store.clone()),
        workspace_resolver: workspace_resolver.clone(),
        parent_wait_slots: Arc::new(dashmap::DashMap::new()),
        recovered_launches: Arc::new(dashmap::DashMap::new()),
    });

    // Root sessions can create and manage child sessions via unified SubAgent tool.
    // The adapter satisfies both ports the tool depends on (`ChildSessionPort`
    // for session lifecycle, `SubagentResolutionPort` for subagent_type config).
    // The model catalog enables `action=list_models` + explicit `create.model`.
    let sub_agent_tool = crate::tools::SubAgentTool::new(adapter.clone(), adapter.clone())
        .with_model_catalog(Arc::new(crate::tools::RegistryModelCatalog::new(
            provider_registry,
        )))
        .with_parent_request_replies(parent_request_replies);
    let tools_with_sub_agent: Arc<dyn ToolExecutor> =
        Arc::new(crate::tools::OverlayToolExecutor::native_subagent(
            base_tools,
            Arc::new(sub_agent_tool.clone()),
        ));

    // Root sessions can manage schedules via `scheduler`.
    // Background schedule runs intentionally use `tools_for_schedules` above and therefore
    // do not get this management tool by default.
    let log_monitor_tool = Arc::new(crate::schedule_app::log_monitor::SupervisorLogMonitorTool {
        store: schedule_store.clone(),
        storage: storage.clone(),
        projects: project_store.clone(),
        workspace: workspace_resolver.clone(),
    });
    let schedule_tasks_tool = Arc::new(crate::schedule_app::ScheduleTasksTool::new(
        schedule_store,
        schedule_manager,
        session_store.clone(),
        storage.clone(),
        config.clone(),
        project_store,
        workspace_resolver,
    ));
    let tools_with_schedule: Arc<dyn ToolExecutor> = Arc::new(
        crate::tools::OverlayToolExecutor::new(tools_with_sub_agent, schedule_tasks_tool),
    );
    let tools_with_schedule: Arc<dyn ToolExecutor> = Arc::new(
        crate::tools::OverlayToolExecutor::new(tools_with_schedule, log_monitor_tool),
    );

    // Session discovery and fresh Root creation already belong to the shared
    // Base. The Supervisor control port keeps its separate legacy authority.
    let tools_with_control: Arc<dyn ToolExecutor> =
        Arc::new(crate::tools::OverlayToolExecutor::new(
            tools_with_schedule,
            Arc::new(
                bamboo_server_tools::SessionControlTool::new(session_messenger.clone())
                    .with_root_creator(root_creator)
                    .with_root_run(root_run)
                    .with_directory(Arc::new(
                        crate::app_state::supervisor_directory::SupervisorSessionDirectory::new(
                            storage.clone(),
                            session_store.clone(),
                        ),
                    )),
            ),
        ));

    // Keep these exact-name compatibility calls registered. The per-session
    // model catalog removes physical broker tools from Root/Child schemas.
    let tools: Arc<dyn ToolExecutor> = match broker {
        Some(b) if !b.endpoint.trim().is_empty() => {
            let with_ask: Arc<dyn ToolExecutor> = Arc::new(crate::tools::OverlayToolExecutor::new(
                tools_with_control,
                Arc::new(
                    crate::tools::AskAgentTool::new(b.endpoint.clone(), b.token.clone())
                        .with_tls_ca_cert(b.tls_ca_cert.clone())
                        .with_deployments(fabric_deployer.registry(), session_store.clone())
                        .with_messenger(session_messenger),
                ),
            ));
            // deploy_agent shares the fabric deployer's registry, so its
            // list/stop covers cluster-deployed workers too (and vice versa).
            let bamboo_bin =
                std::env::current_exe().unwrap_or_else(|_| std::path::PathBuf::from("bamboo"));
            let with_deploy: Arc<dyn ToolExecutor> =
                Arc::new(crate::tools::OverlayToolExecutor::new(
                    with_ask,
                    Arc::new(
                        crate::tools::DeployAgentTool::new(
                            b.endpoint,
                            b.token,
                            bamboo_bin,
                            fabric_deployer.registry(),
                            config.clone(),
                        )
                        .with_tls_ca_cert(b.tls_ca_cert)
                        .with_actor_store(session_store)
                        .with_child_port(adapter),
                    ),
                ));
            // `cluster`: progressive-disclosure inventory (list/describe/status)
            // + dispatch (deploy/stop) via the SAME shared deploy engine.
            Arc::new(crate::tools::OverlayToolExecutor::new(
                with_deploy,
                Arc::new(crate::tools::ClusterTool::new(config, fabric_deployer)),
            ))
        }
        _ => tools_with_control,
    };
    // Only the canonical tool passed to Child runners gets the Child schema.
    // The Root overlay and coordinator keep the full catalog.
    (tools, Arc::new(sub_agent_tool.for_child_catalog()))
}

#[cfg(test)]
mod native_ceiling_tests {
    use super::*;
    use bamboo_agent_core::{
        Tool, ToolCall, ToolCtx, ToolError, ToolOutcome, ToolResult, ToolSchema,
    };
    use bamboo_engine::external_agents::runtime::NativeToolCeilingSource;
    use serde_json::json;

    struct Foreign(&'static str);
    #[async_trait::async_trait]
    impl Tool for Foreign {
        fn name(&self) -> &str {
            self.0
        }
        fn description(&self) -> &str {
            "foreign owner"
        }
        fn parameters_schema(&self) -> serde_json::Value {
            json!({"type":"object"})
        }
        async fn invoke(&self, _: serde_json::Value, _: ToolCtx) -> Result<ToolOutcome, ToolError> {
            panic!("ownership observation must not invoke")
        }
    }
    struct Unknown(Arc<dyn ToolExecutor>);
    #[async_trait::async_trait]
    impl ToolExecutor for Unknown {
        async fn execute(&self, _: &ToolCall) -> Result<ToolResult, ToolError> {
            panic!("must not dispatch")
        }
        fn list_tools(&self) -> Vec<ToolSchema> {
            self.0.list_tools()
        }
    }
    fn source(home: &std::path::Path) -> HostNativeToolCeiling {
        let builtin = Arc::new(bamboo_tools::BuiltinToolExecutor::new());
        HostNativeToolCeiling {
            base: builtin.clone(),
            builtin,
            config: Arc::new(RwLock::new(Config::default())),
            projects: Arc::new(bamboo_projects::ProjectStore::open(home).unwrap()),
        }
    }

    #[tokio::test]
    async fn ticket_ceiling_selects_only_host_builtin_task_and_shells_stay_outside_ticket_scope() {
        let home = tempfile::tempdir().unwrap();
        let mut source = source(home.path());
        let mut child = bamboo_domain::Session::new_child("ticket-child", "root", "", "");
        assert_eq!(
            source.observe(&child).await.unwrap(),
            [
                "Edit",
                "Glob",
                "Read",
                "Write",
                "exec_command",
                "write_stdin"
            ]
        );
        child.metadata.insert(
            bamboo_engine::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY.into(),
            "assignment".into(),
        );
        assert_eq!(source.observe(&child).await.unwrap(), ["Task"]);
        source.base = Arc::new(crate::tools::OverlayToolExecutor::new(
            source.base.clone(),
            Arc::new(Foreign("Task")),
        ));
        assert!(source.observe(&child).await.unwrap().is_empty());
        source.base = source.builtin.clone();
        source.config.write().await.tools.disabled = vec!["Task".into()];
        assert!(source.observe(&child).await.unwrap().is_empty());
    }
    #[tokio::test]
    async fn native_ceiling_preserves_exact_frozen_profile_grants() {
        use sha2::{Digest, Sha256};
        let home = tempfile::tempdir().unwrap();
        let source = source(home.path());
        let parent = bamboo_domain::Session::new("profile-parent", "model");
        for (tools, read_only) in [
            (vec!["Bash"], false),
            (vec!["exec_command", "write_stdin"], false),
            (vec!["Glob", "Read"], true),
            (vec!["Read", "ViewImage"], true),
            (vec![], true),
        ] {
            let mut child =
                bamboo_domain::Session::new_child_of("profile-child", &parent, "model", "role");
            child
                .agent_runtime_state
                .get_or_insert_with(Default::default)
                .read_only = read_only;
            let prompt = "frozen selected role";
            child
                .metadata
                .insert("base_system_prompt".into(), prompt.into());
            child.add_message(bamboo_domain::Message::system(prompt));
            child.metadata.insert(
                bamboo_engine::session_app::child_session::named_profile::NAMED_PROFILE_BINDING_KEY
                    .into(),
                json!({
                    "version": 1, "name": "role", "source": "global", "project_id": null,
                    "scope_project_id": null, "revision": "0".repeat(64),
                    "child_id": child.id, "child_created_at": child.created_at,
                    "parent_id": parent.id, "root_id": child.root_session_id,
                    "model": child.model, "model_ref": child.model_ref, "read_only": read_only,
                    "prompt_sha256": hex::encode(Sha256::digest(prompt.as_bytes())), "tools": tools,
                })
                .to_string(),
            );
            let expected = if tools == ["Bash"] { vec![] } else { tools };
            assert_eq!(source.observe(&child).await.unwrap(), expected);
        }
    }

    #[tokio::test]
    async fn legacy_shell_denials_cover_polled_native_sessions_without_suffix_matching() {
        let home = tempfile::tempdir().unwrap();
        let mut source = source(home.path());
        let mut child = bamboo_domain::Session::new_child("denied-child", "root", "", "");
        for reference in ["bash", "Bash", "default::execute_command"] {
            child.metadata.insert(
                "disabled_tools".into(),
                serde_json::to_string(&[reference]).unwrap(),
            );
            assert_eq!(
                source.observe(&child).await.unwrap(),
                ["Edit", "Glob", "Read", "Write"]
            );
        }
        child
            .metadata
            .insert("disabled_tools".into(), "[\"BashOutput\"]".into());
        let tools = source.observe(&child).await.unwrap();
        assert!(tools.contains(&"exec_command".into()));
        assert!(!tools.contains(&"write_stdin".into()));

        source.base = Arc::new(crate::tools::OverlayToolExecutor::new(
            source.base.clone(),
            Arc::new(Foreign("vendor::Bash")),
        ));
        child
            .metadata
            .insert("disabled_tools".into(), "[\"vendor::Bash\"]".into());
        let tools = source.observe(&child).await.unwrap();
        assert!(tools.contains(&"exec_command".into()));
        assert!(tools.contains(&"write_stdin".into()));
    }
    #[tokio::test]
    async fn native_owner_uses_complete_composite_overlay_exact_before_alias_and_config() {
        let home = tempfile::tempdir().unwrap();
        let mut source = source(home.path());
        let secondary = Arc::new(
            bamboo_tools::BuiltinToolExecutorBuilder::new()
                .with_tool(Foreign("apply_patch"))
                .unwrap()
                .build(),
        );
        source.base = Arc::new(bamboo_mcp::executor::CompositeToolExecutor::new(
            source.builtin.clone(),
            secondary,
        ));
        source.config.write().await.tools.disabled =
            vec!["apply_patch".into(), "Bash".into(), "Write".into()];
        let session = bamboo_domain::Session::new("owner-root", "");
        assert_eq!(
            source.observe(&session).await.unwrap(),
            ["Edit", "Glob", "Read"]
        );
        source.base = Arc::new(crate::tools::OverlayToolExecutor::new(
            source.base.clone(),
            Arc::new(Foreign("apply_patch")),
        ));
        assert_eq!(
            source.observe(&session).await.unwrap(),
            ["Edit", "Glob", "Read"]
        );
        source.base = Arc::new(crate::tools::OverlayToolExecutor::new(
            source.base.clone(),
            Arc::new(Foreign("Edit")),
        ));
        assert_eq!(source.observe(&session).await.unwrap(), ["Glob", "Read"]);
        source.base = source.builtin.clone();
        // No actual apply_patch owner now: the same disabled reference aliases Edit.
        assert_eq!(source.observe(&session).await.unwrap(), ["Glob", "Read"]);
        source.config.write().await.tools.disabled.clear();
        source.base = Arc::new(Unknown(source.builtin.clone()));
        assert_eq!(
            source.observe(&session).await.unwrap_err(),
            "native_tool_ceiling_owner_unknown"
        );
    }
    #[tokio::test]
    async fn native_owner_rejects_spoofed_actual_registry_and_closed_project_identity() {
        let home = tempfile::tempdir().unwrap();
        let source = source(home.path());
        let mut session = bamboo_domain::Session::new("project-root", "");
        let project = source
            .projects
            .create("active without workspace", None)
            .unwrap();
        let mut foreign = source.projects.create("foreign fixture", None).unwrap();
        session.set_project_id_meta(project.id.as_str());
        assert_eq!(source.observe(&session).await.unwrap().len(), 6);
        session
            .metadata
            .insert("project_id".into(), "another-project".into());
        assert!(source.observe(&session).await.is_err());
        session.set_project_id_meta("malformed/project");
        assert!(source.observe(&session).await.is_err());
        session.set_project_id_meta("missing-project");
        assert!(source.observe(&session).await.is_err());
        session.set_project_id_meta(project.id.as_str());
        source
            .projects
            .archive(&project.id, project.revision)
            .unwrap();
        assert!(source.observe(&session).await.is_err());
        let foreign_id = foreign.id.clone();
        let path = source.projects.paths().manifest_path(&foreign_id);
        foreign.id = bamboo_domain::ProjectId::new();
        std::fs::write(&path, serde_json::to_vec(&foreign).unwrap()).unwrap();
        let backup = path.with_file_name("project.json.bak");
        if backup.exists() {
            std::fs::remove_file(backup).unwrap();
        }
        session.set_project_id_meta(foreign_id.as_str());
        assert!(source.observe(&session).await.is_err());
        std::fs::write(&path, "invalid manifest").unwrap();
        assert!(source.observe(&session).await.is_err());
        session.clear_project_id_meta();
        assert!(source.builtin.registry().unregister("Write"));
        source.builtin.register_tool(Foreign("Write")).unwrap();
        assert!(!source
            .observe(&session)
            .await
            .unwrap()
            .contains(&"Write".into()));
    }
}

#[cfg(test)]
mod session_message_assembly_tests {
    use super::*;
    use bamboo_agent_core::tools::{FunctionCall, Tool, ToolMutability};
    use bamboo_agent_core::{Session, ToolCall, ToolExecutionContext};
    use serde_json::json;

    fn call(action: &str) -> ToolCall {
        ToolCall {
            id: format!("installed-peer-{action}"),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "session_message".into(),
                arguments: match action {
                    "send" => json!({"action": action, "target_session_id": "peer-child", "operation_id": "blocked-send", "message": "must not enqueue"}),
                    "reply" => json!({"action": action, "reply_to": "unreceived", "operation_id": "blocked-reply", "message": "must not enqueue"}),
                    _ => json!({"action": action}),
                }.to_string(),
            },
        }
    }

    #[tokio::test]
    async fn installed_peer_tool_is_shared_across_surfaces_and_preserves_read_only_posture() {
        let home = tempfile::tempdir().unwrap();
        let state = super::super::AppState::new_with_provider(
            home.path().to_path_buf(),
            Config::default(),
            Arc::new(super::super::UnconfiguredProvider {
                message: "tool assembly must not call a model".into(),
            }),
        )
        .await
        .unwrap();
        let mut root = Session::new("peer-root", "model");
        root.set_root_orchestration_only(true).unwrap();
        assert!(root.allows_model_tool_execution("session_message"));
        let mut child = Session::new_child_of("peer-child", &root, "model", "Child");
        let mut nested = Session::new_child_of("peer-nested", &child, "model", "Nested");
        for session in [&mut root, &mut child, &mut nested] {
            state.session_repo.save(session).await.unwrap();
        }
        let expected =
            bamboo_server_tools::SessionMessageTool::new(state.session_messenger.clone())
                .with_scoped_sender(Arc::new(
                    bamboo_server_tools::scoped_session_messaging::CanonicalSessionSendAdapter::new(
                        state.storage.clone(),
                        state.session_messenger.clone(),
                    ),
                ))
                .to_schema();
        assert_eq!(
            bamboo_domain::capability_loading_class_for_reference("session_message"),
            bamboo_domain::CapabilityLoadingClass::Deferred
        );
        assert!(Arc::ptr_eq(
            state.agent.default_tools(),
            &state.tools_for(crate::tools::ToolSurface::Base)
        ));
        for (surface, session) in [
            (crate::tools::ToolSurface::Base, &root),
            (crate::tools::ToolSurface::Root, &root),
            (crate::tools::ToolSurface::Child, &child),
            (crate::tools::ToolSurface::Child, &nested),
            (crate::tools::ToolSurface::WithTask, &child),
        ] {
            let tools = state.tools_for(surface);
            for kind in bamboo_agent_core::tools::FrameworkSessionToolKind::ALL {
                let proof = tools
                    .framework_session_tool_for_exact(kind.execution_name())
                    .unwrap();
                assert_eq!(proof.kind(), kind);
                assert!(Arc::ptr_eq(
                    &proof.instance(),
                    &tools
                        .tool_instance_for_exact(kind.execution_name())
                        .unwrap()
                ));
            }
            assert!(tools.owns_exact_tool("session_message"));
            assert_eq!(
                tools.execution_contract_for_exact("session_message"),
                Some(bamboo_server_tools::session_message::SCOPED_SESSION_SEND_EXECUTION_CONTRACT)
            );
            assert!(tools
                .execution_contract_for_exact("default::session_message")
                .is_none());
            let schemas = tools.list_tools();
            let matching: Vec<_> = schemas
                .iter()
                .filter(|schema| schema.function.name == "session_message")
                .collect();
            assert_eq!(matching.len(), 1, "{surface:?}");
            assert_eq!(
                serde_json::to_value(matching[0]).unwrap(),
                serde_json::to_value(&expected).unwrap()
            );
            for action in ["list_targets", "send", "reply"] {
                let call = call(action);
                assert_eq!(
                    tools.call_parallel_classification(&call),
                    if action == "list_targets" {
                        (ToolMutability::ReadOnly, true)
                    } else {
                        (ToolMutability::Mutating, false)
                    }
                );
                let mut ctx = ToolExecutionContext::none(&call.id);
                ctx.session_id = Some(&session.id);
                ctx.root_session_id = Some(&session.root_session_id);
                ctx.plan_read_only = true;
                ctx.bypass_permissions = true;
                ctx.auto_approve_permissions = true;
                let result = tools.execute_with_context(&call, ctx).await;
                if action == "list_targets" {
                    let result = result.unwrap();
                    assert!(result.success);
                    let listing: serde_json::Value = serde_json::from_str(&result.result).unwrap();
                    assert_eq!(listing["truncated"], false);
                    let targets = listing["targets"].as_array().unwrap();
                    assert_eq!(targets.len(), 2);
                    assert!(targets
                        .iter()
                        .all(|target| target["session_id"] != session.id));
                } else {
                    assert!(result.is_err(), "{surface:?} {action}");
                }
            }
        }
        for session in [&root, &child, &nested] {
            let inbox = state.session_inbox.inspect(&session.id).await.unwrap();
            assert_eq!(inbox.pending + inbox.claimed, 0);
        }
    }

    #[tokio::test]
    async fn installed_scoped_send_requires_original_caller_and_retains_legacy_deny() {
        use bamboo_agent_core::tools::with_executing_session_caller;
        use bamboo_domain::SessionCallerReference;
        use bamboo_tools::permission::{PermissionRule, PermissionType};

        let home = tempfile::tempdir().unwrap();
        let state = super::super::AppState::new_with_provider(
            home.path().to_path_buf(),
            Config::default(),
            Arc::new(super::super::UnconfiguredProvider {
                message: "no model in scoped send assembly".into(),
            }),
        )
        .await
        .unwrap();
        let root = Session::new("installed-root", "model");
        let source = Session::new_child_of("installed-source", &root, "model", "source");
        let target = Session::new_child_of("installed-target", &root, "model", "target");
        for session in [&root, &source, &target] {
            state.storage.save_session(session).await.unwrap();
        }
        let tools = state.tools_for(crate::tools::ToolSurface::Base);
        let config = state.permission_checker.permission_config().unwrap();
        config.set_enabled(false);
        let legacy_resource = format!("session_control followup {}", target.id);
        config.add_rule(PermissionRule::new(
            PermissionType::ExecuteCommand,
            &legacy_resource,
            false,
        ));
        let call = ToolCall {
            id: "installed-original-send".into(), tool_type: "function".into(),
            function: FunctionCall { name: "session_message".into(), arguments: json!({
                "action":"send", "target_session_id":target.id, "operation_id":"installed-operation",
                "message":"bounded assembly input", "delivery_intent":"queue_only",
            }).to_string() },
        };
        let mut ctx = ToolExecutionContext::none(&call.id);
        ctx.session_id = Some(&source.id);
        let error = with_executing_session_caller(
            Some(Arc::new(SessionCallerReference::from(&source))),
            tools.execute_with_context(&call, ctx),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("legacy followup policy"));
        assert_eq!(
            state
                .session_inbox
                .inspect(&target.id)
                .await
                .unwrap()
                .generation,
            0
        );
        assert!(config.remove_rule(PermissionType::ExecuteCommand, &legacy_resource));
        let mut missing = ToolExecutionContext::none(&call.id);
        missing.session_id = Some(&source.id);
        assert!(tools
            .execute_with_context(&call, missing)
            .await
            .unwrap_err()
            .to_string()
            .contains("authority_unavailable"));
        let mut ctx = ToolExecutionContext::none(&call.id);
        ctx.session_id = Some(&source.id);
        let receipt = with_executing_session_caller(
            Some(Arc::new(SessionCallerReference::from(&source))),
            tools.execute_with_context(&call, ctx),
        )
        .await
        .unwrap();
        let receipt: serde_json::Value = serde_json::from_str(&receipt.result).unwrap();
        assert_eq!(receipt["admitted"], true);
        assert_eq!(receipt["terminal"], "not_observed");
        assert_eq!(
            state
                .session_inbox
                .inspect(&target.id)
                .await
                .unwrap()
                .generation,
            1
        );
        assert!(state
            .storage
            .load_session(&target.id)
            .await
            .unwrap()
            .unwrap()
            .messages
            .is_empty());
        // The actual Base has one message overlay, so native Ask reaches the
        // caller and a generation-bound Once is consumed by one evaluation.
        config.set_enabled(true);
        config.set_ask_rules(["session_control".into()]);
        config.add_rule(PermissionRule::new(
            PermissionType::ExecuteCommand,
            "session_message send",
            true,
        ));
        let mut once = call.clone();
        once.id = "installed-once-send".into();
        let mut args: serde_json::Value = serde_json::from_str(&once.function.arguments).unwrap();
        args["operation_id"] = json!("installed-once-operation");
        once.function.arguments = args.to_string();
        let (tx, _rx) = tokio::sync::mpsc::channel(4);
        let mut pending_ctx = ToolExecutionContext::none(&once.id);
        pending_ctx.session_id = Some(&source.id);
        pending_ctx.event_tx = Some(&tx);
        let pending = tools
            .execute_with_context(&once, pending_ctx)
            .await
            .unwrap();
        let payload: serde_json::Value = serde_json::from_str(&pending.result).unwrap();
        let request: bamboo_tools::permission::PermissionRequest =
            serde_json::from_value(payload["permission_request"].clone()).unwrap();
        assert_eq!(request.tool_name, "session_message");
        assert_eq!(request.resource, "session_message send");
        assert_eq!(
            state
                .session_inbox
                .inspect(&target.id)
                .await
                .unwrap()
                .generation,
            1
        );
        config
            .grant_once_for_generation(
                &source.id,
                &once.id,
                &request.request_generation,
                PermissionType::ExecuteCommand,
                request.resource.clone(),
            )
            .unwrap();
        let mut replay = ToolExecutionContext::none(&once.id);
        replay.session_id = Some(&source.id);
        let receipt = bamboo_tools::permission::with_permission_replay_generation(
            &source.id,
            &once.id,
            Some(&request.request_generation),
            with_executing_session_caller(
                Some(Arc::new(SessionCallerReference::from(&source))),
                tools.execute_with_context(&once, replay),
            ),
        )
        .await
        .unwrap();
        let receipt: serde_json::Value = serde_json::from_str(&receipt.result).unwrap();
        assert_eq!(receipt["admitted"], true);
        assert_eq!(receipt["terminal"], "not_observed");
        assert_eq!(
            state
                .session_inbox
                .inspect(&target.id)
                .await
                .unwrap()
                .generation,
            2
        );
        assert!(!config.consume_once(
            &source.id,
            &once.id,
            PermissionType::ExecuteCommand,
            "session_message send"
        ));
    }

    #[tokio::test]
    async fn ordinary_root_can_inspect_and_page_another_projects_visible_history() {
        use bamboo_agent_core::tools::{with_executing_session_caller, ToolError};
        use bamboo_agent_core::Message;
        use bamboo_domain::SessionCallerReference;

        async fn history(
            tools: &dyn ToolExecutor,
            caller: &Session,
            original: bool,
            args: serde_json::Value,
        ) -> Result<serde_json::Value, ToolError> {
            let call = ToolCall {
                id: "current-user-peer-history".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "session_history".into(),
                    arguments: args.to_string(),
                },
            };
            let bound = tools.for_session(caller).unwrap();
            let mut ctx = ToolExecutionContext::none(&call.id);
            ctx.session_id = Some(&caller.id);
            let result = with_executing_session_caller(
                original.then(|| Arc::new(SessionCallerReference::from(caller))),
                bound.execute_with_context(&call, ctx),
            )
            .await?;
            assert!(result.success, "{}", result.result);
            Ok(serde_json::from_str(&result.result).unwrap())
        }

        let home = tempfile::tempdir().unwrap();
        let state = super::super::AppState::new_with_provider(
            home.path().into(),
            Config::default(),
            Arc::new(super::super::UnconfiguredProvider {
                message: "History reads require no model call".into(),
            }),
        )
        .await
        .unwrap();
        let mut caller = Session::new("history-caller", "model");
        caller.set_project_id_meta("caller-project");
        let mut target = Session::new("history-target", "model");
        target.set_project_id_meta("different-project");
        let mut child = Session::new_child_of("history-child", &caller, "model", "child");
        child.set_project_id_meta("caller-project");
        child.add_message(Message::assistant("saved child output", None));
        let mut connect = Session::new("history-connect", "model");
        connect.metadata.insert(
            bamboo_domain::CONNECT_SESSION_ORIGIN_KEY.into(),
            "fake:external-chat:sender".into(),
        );
        connect.add_message(Message::user("Connect chat history"));
        target.add_message(Message::system("internal system instructions"));
        let mut archived = Message::user("an archived question");
        archived.compressed = true;
        let archived_id = archived.id.clone();
        target.add_message(archived);
        target.add_message(Message::assistant("saved progress", None));
        let mut hidden = Message::assistant("hidden runtime output", None);
        hidden.metadata = Some(json!({"hidden_from_ui":true}));
        target.add_message(hidden);
        for session in [&caller, &target, &child, &connect] {
            state.storage.save_session(session).await.unwrap();
        }

        let tools = state.tools_for(crate::tools::ToolSurface::Root);
        let inspect = json!({"action":"inspect","session_id":target.id,"max_chars":8000});
        let progress = history(tools.as_ref(), &caller, true, inspect.clone())
            .await
            .unwrap();
        assert_eq!(
            progress["latest_visible_assistant_excerpt"]["content"],
            "saved progress"
        );
        assert_eq!(progress["status_is_live"], false);
        let mut read = json!({"action":"read_messages","session_id":target.id,"from_end":false,"limit":1,"include_system":true,"include_tool":true});
        let page = history(tools.as_ref(), &caller, true, read.clone())
            .await
            .unwrap();
        assert_eq!(page["message_count_filtered"], 2);
        assert_eq!(page["messages"][0]["id"], archived_id);
        assert_eq!(page["messages"][0]["content"], "an archived question");
        read["offset"] = json!(1);
        let next = history(tools.as_ref(), &caller, true, read.clone())
            .await
            .unwrap();
        assert_eq!(next["messages"][0]["content"], "saved progress");
        let child_page = history(
            tools.as_ref(),
            &caller,
            true,
            json!({"action":"read_messages","session_id":child.id}),
        )
        .await
        .unwrap();
        assert_eq!(child_page["messages"][0]["content"], "saved child output");
        let connect_own = history(
            tools.as_ref(),
            &connect,
            true,
            json!({"action":"read_messages","session_id":connect.id}),
        )
        .await
        .unwrap();
        assert_eq!(
            connect_own["messages"][0]["content"],
            "Connect chat history"
        );
        for request in [inspect.clone(), read.clone()] {
            let error = history(tools.as_ref(), &connect, true, request)
                .await
                .unwrap_err();
            assert!(error.to_string().contains("Connect chat"), "{error}");
        }

        assert!(history(tools.as_ref(), &caller, false, inspect.clone())
            .await
            .is_err());
        let mut stale = caller.clone();
        stale.created_at += chrono::Duration::seconds(1);
        assert!(history(tools.as_ref(), &stale, true, inspect.clone())
            .await
            .is_err());
        assert!(history(tools.as_ref(), &child, true, inspect)
            .await
            .is_err());
        assert!(history(tools.as_ref(), &child, true, read).await.is_err());
    }

    #[tokio::test]
    async fn root_installed_history_routes_explicit_host_scope_without_opening_raw_peer_history() {
        use bamboo_agent_core::tools::with_executing_session_caller;
        use bamboo_domain::{
            HostScopeSessionObservation, HostSessionRight, HostSessionScopeBinding,
            HostSessionTargetScope, SessionCallerReference, HOST_SESSION_SCOPE_VERSION,
        };

        let home = tempfile::tempdir().unwrap();
        let state = super::super::AppState::new_with_provider(
            home.path().into(),
            Config::default(),
            Arc::new(super::super::UnconfiguredProvider {
                message: "Host discovery must never call a model".into(),
            }),
        )
        .await
        .unwrap();
        let caller = Session::new("installed-host-reader", "model");
        let mut target = Session::new("installed-host-target", "model");
        target.set_project_id_meta("explicit-target-project");
        for session in [&caller, &target] {
            state.storage.save_session(session).await.unwrap();
        }
        state
            .session_store
            .install_host_session_scope(
                0,
                HostSessionScopeBinding {
                    schema_version: HOST_SESSION_SCOPE_VERSION,
                    grant_id: uuid::Uuid::new_v4(),
                    revision: 1,
                    caller: HostScopeSessionObservation::capture(&caller, vec![]).unwrap(),
                    targets: [(
                        target.id.clone(),
                        HostSessionTargetScope {
                            observation: HostScopeSessionObservation::capture(&target, vec![])
                                .unwrap(),
                            rights: [HostSessionRight::ListMetadata].into(),
                        },
                    )]
                    .into(),
                    creates: Default::default(),
                },
            )
            .await
            .unwrap();
        for surface in [
            crate::tools::ToolSurface::Base,
            crate::tools::ToolSurface::Root,
            crate::tools::ToolSurface::Child,
            crate::tools::ToolSurface::WithTask,
        ] {
            let tools = state.tools_for(surface);
            for (action, allowed) in [
                ("list", true),
                ("inspect", false),
                ("get_meta", false),
                ("read_messages", false),
            ] {
                let args = if action == "list" {
                    json!({"action":"list"})
                } else {
                    json!({"action":action,"session_id":target.id})
                };
                let call = ToolCall {
                    id: format!("installed-host-{action}"),
                    tool_type: "function".into(),
                    function: FunctionCall {
                        name: "session_history".into(),
                        arguments: args.to_string(),
                    },
                };
                let mut ctx = ToolExecutionContext::none(&call.id);
                ctx.session_id = Some(&caller.id);
                ctx.plan_read_only = true;
                let observed = with_executing_session_caller(
                    Some(Arc::new(SessionCallerReference::from(&caller))),
                    tools.execute_with_context(&call, ctx),
                )
                .await;
                if allowed {
                    let page: serde_json::Value =
                        serde_json::from_str(&observed.unwrap().result).unwrap();
                    assert_eq!(page["sessions"][0]["session_id"], target.id);
                    assert_eq!(page["sessions"][0]["authorization_revision"], 1);
                } else {
                    assert!(observed.is_err());
                }
            }
        }
        state
            .session_store
            .revoke_host_session_scope(&caller.id, 1)
            .await
            .unwrap();
        assert!(state
            .storage
            .load_current_user_peer_session(&SessionCallerReference::from(&caller), &target.id)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn base_defaults_and_schedule_surface_share_framework_instances_without_implicit_root_scope(
    ) {
        use bamboo_agent_core::tools::{
            with_executing_session_caller, FRAMEWORK_ROOT_SPAWN_CONTRACT_V1,
        };
        let home = tempfile::tempdir().unwrap();
        let state = super::super::AppState::new_with_provider(
            home.path().into(),
            Config::default(),
            Arc::new(super::super::UnconfiguredProvider {
                message: "assembly must not call a model".into(),
            }),
        )
        .await
        .unwrap();
        let base = state.tools_for(crate::tools::ToolSurface::Base);
        assert!(Arc::ptr_eq(state.agent.default_tools(), &base));
        let caller = Session::new("base-default-fresh-caller", "model");
        state.storage.save_session(&caller).await.unwrap();
        for surface in [
            crate::tools::ToolSurface::Base,
            crate::tools::ToolSurface::Root,
            crate::tools::ToolSurface::Child,
            crate::tools::ToolSurface::WithTask,
        ] {
            let tools = state.tools_for(surface);
            for name in [
                "session_history",
                "session_history_current",
                "spawn_session",
                "session_message",
            ] {
                assert!(
                    std::ptr::addr_eq(
                        base.exact_tool_owner(name).unwrap(),
                        tools.exact_tool_owner(name).unwrap()
                    ),
                    "shared actual owner {surface:?}/{name}"
                );
            }
            assert_eq!(
                tools.execution_contract_for_exact("spawn_session"),
                Some(FRAMEWORK_ROOT_SPAWN_CONTRACT_V1)
            );
            let call = ToolCall { id:format!("blocked-base-spawn-{surface:?}"), tool_type:"function".into(), function:FunctionCall {
                name:"spawnSession".into(), arguments:json!({
                    "operation_id":uuid::Uuid::new_v4(), "expected_state_revision":0,
                    "project_id":"ungranted-project", "workspace_path":"/ungranted/workspace", "message":"must remain blocked"
                }).to_string(),
            }};
            let mut ctx = ToolExecutionContext::none(&call.id);
            ctx.session_id = Some(&caller.id);
            let bound = tools.for_session(&caller).expect("actual Session binding");
            let error = with_executing_session_caller(
                Some(Arc::new(bamboo_domain::SessionCallerReference::from(
                    &caller,
                ))),
                bound.execute_with_context(&call, ctx),
            )
            .await
            .unwrap_err();
            assert!(
                error.to_string().contains("scope_unavailable"),
                "{surface:?}: {error}"
            );
        }
        // This tests the stored application surfaces. LocalChildTools still
        // needs its separate Host framework proof; no native ceiling is widened.
    }
}

#[cfg(test)]
mod legacy_skill_assembly_tests {
    use super::*;
    use bamboo_agent_core::tools::FunctionCall;
    use bamboo_agent_core::{Message, Session, Tool, ToolCall, ToolExecutionContext};
    use serde_json::json;

    fn call(name: &str, skill: &str) -> ToolCall {
        ToolCall {
            id: format!("assembly-{name}"),
            tool_type: "function".into(),
            function: FunctionCall {
                name: name.into(),
                arguments: json!({"skill_id": skill, "resource_path": "references/proof.txt"})
                    .to_string(),
            },
        }
    }

    #[tokio::test]
    async fn legacy_assembly_real_server_project_context_and_policy_parity() {
        for provider_fails in [false, true] {
            let home = tempfile::tempdir().unwrap();
            let policy = bamboo_tools::permission::PermissionConfig::new();
            policy.set_enabled(true);
            bamboo_tools::permission::storage::PermissionStorage::new(home.path())
                .save(&policy)
                .await
                .unwrap();
            let state = super::super::AppState::new_with_provider(
                home.path().to_path_buf(),
                Config::default(),
                Arc::new(super::super::UnconfiguredProvider {
                    message: "assembly test must not call a model".into(),
                }),
            )
            .await
            .unwrap();
            let project = state.project_store.create("Assembly", None).unwrap();
            let skill_dir = state
                .project_store
                .paths()
                .project_home(&project.id)
                .join("skills/assembly-project");
            std::fs::create_dir_all(skill_dir.join("references")).unwrap();
            std::fs::write(skill_dir.join("SKILL.md"), "---\nname: assembly-project\ndescription: Assembly project\nmetadata:\n  dynamic_context:\n    - id: proof\n      tool: Read\n      input: {path: provider.txt}\n      max_chars: 512\n      timeout_ms: 1000\n---\nPROJECT_INSTRUCTIONS\n").unwrap();
            std::fs::write(skill_dir.join("references/proof.txt"), "PROJECT_RESOURCE\n").unwrap();
            let workspace = home.path().join("workspace");
            std::fs::create_dir_all(&workspace).unwrap();
            if provider_fails {
                std::fs::File::create(workspace.join("provider.txt"))
                    .unwrap()
                    .set_len(64 * 1024 * 1024)
                    .unwrap();
            } else {
                std::fs::write(workspace.join("provider.txt"), "REAL_BASE_PROVIDER\n").unwrap();
            }
            let mut session = Session::new("assembly-server", "test-model");
            session.set_project_id_meta(project.id.to_string());
            session.set_workspace_path_meta(workspace.to_string_lossy().into_owned());
            session.metadata.insert(
                bamboo_skills::runtime_metadata::SKILL_RUNTIME_SELECTED_SKILL_IDS_KEY.into(),
                "[\"assembly-project\"]".into(),
            );
            session
                .metadata
                .insert("unrelated".into(), "retained".into());
            session.add_message(Message::user("use assembly-project"));
            state.session_repo.save(&mut session).await.unwrap();
            let tools = state.agent.default_tools();
            assert!(Arc::ptr_eq(
                tools,
                &state.tools_for(crate::tools::ToolSurface::Base)
            ));
            let schemas = tools.list_tools();
            assert!(schemas
                .windows(2)
                .all(|pair| pair[0].function.name < pair[1].function.name));
            for schema in [
                crate::tools::LoadSkillTool::new(
                    state.skill_manager.clone(),
                    state.config.clone(),
                    state.session_repo.clone(),
                )
                .to_schema(),
                crate::tools::ReadSkillResourceTool::new(
                    state.skill_manager.clone(),
                    state.config.clone(),
                    state.session_repo.clone(),
                )
                .to_schema(),
            ] {
                let matching: Vec<_> = schemas
                    .iter()
                    .filter(|s| s.function.name == schema.function.name)
                    .collect();
                assert_eq!(matching.len(), 1);
                assert_eq!(
                    serde_json::to_value(matching[0]).unwrap(),
                    serde_json::to_value(schema).unwrap()
                );
            }
            assert!(!tools.owns_exact_tool("skills_list"));
            assert!(!tools.owns_exact_tool("skills_read"));
            let load = call("load_skill", "assembly-project");
            let mut ctx = ToolExecutionContext::none(&load.id);
            ctx.session_id = Some(&session.id);
            ctx.root_session_id = Some(&session.root_session_id);
            ctx.bypass_permissions = true;
            let result = tools.execute_with_context(&load, ctx).await.unwrap();
            assert!(result.success);
            let receipt: serde_json::Value = serde_json::from_str(&result.result).unwrap();
            // Non-stopping degraded context retains the original active receipt.
            assert_eq!(receipt["activation_status"], "active");
            let saved = state
                .storage
                .load_session(&session.id)
                .await
                .unwrap()
                .unwrap();
            let active: bamboo_skills::ActiveWorkflow =
                serde_json::from_str(&saved.metadata[bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY])
                    .unwrap();
            assert_eq!(active.dynamic_context.len(), 1);
            assert_eq!(
                active.dynamic_context[0].provenance,
                "registered_tool_permission_checked"
            );
            if provider_fails {
                assert_eq!(
                    active.dynamic_context[0].status,
                    bamboo_skills::WorkflowActivationStatus::Degraded
                );
                assert!(active.dynamic_context[0].content.is_empty());
                assert!(active.dynamic_context[0].diagnostic.is_some());
            } else {
                assert!(active.dynamic_context[0]
                    .content
                    .contains("REAL_BASE_PROVIDER"));
            }
            assert_eq!(saved.metadata["unrelated"], "retained");
            assert!(saved.metadata
                [bamboo_skills::runtime_metadata::LAST_LOADED_SKILL_SUMMARY_METADATA_KEY]
                .contains("assembly-project"));
            let read = call("read_skill_resource", "assembly-project");
            let mut ctx = ToolExecutionContext::none(&read.id);
            ctx.session_id = Some(&session.id);
            let read_result = tools.execute_with_context(&read, ctx).await.unwrap();
            assert!(read_result.success && read_result.result.contains("PROJECT_RESOURCE"));
            let saved = state
                .storage
                .load_session(&session.id)
                .await
                .unwrap()
                .unwrap();
            assert!(saved.metadata
                [bamboo_skills::runtime_metadata::LAST_RESOURCE_READ_SUMMARY_METADATA_KEY]
                .contains("references/proof.txt"));
            state.config.write().await.skills.disabled = vec!["assembly-project".into()];
            let mut ctx = ToolExecutionContext::none(&load.id);
            ctx.session_id = Some(&session.id);
            assert!(tools.execute_with_context(&load, ctx).await.is_err());
        }
    }
}
