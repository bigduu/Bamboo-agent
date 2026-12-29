//! `bamboo broker-agent serve`: a long-lived agent that connects to a central
//! message broker and answers Ask/Task for its own mailbox (query/steer modes).
//!
//! Location-independent: deploy it as a local subprocess, in a Docker container,
//! or on a remote host — it only needs `--broker <ws>` + `--token`. This is the
//! "deploy somewhere to do work / be asked" half of the broker topology; the
//! orchestrator reaches it purely by `--id` (its mailbox key), never caring where
//! it runs.

use std::sync::Arc;

use bamboo_subagent::provision::{ChildIdentity, ExecutorSpec, ModelRefSpec, ProvisionSpec};
use bamboo_subagent::{AgentRef, EchoExecutor};
use tokio_util::sync::CancellationToken;

use crate::subagent_worker::BambooRuntimeExecutor;

mod paired;

/// Install a graceful-stop signal handler and return the [`CancellationToken`]
/// it trips: SIGTERM (or ctrl_c, if SIGTERM can't be installed / on non-unix)
/// wired into [`bamboo_broker::serve_executor_with_shutdown`] so the worker
/// stops pulling new Ask/Task/Run work and drains whatever's in flight instead
/// of being hard-killed mid-answer when `deploy_agent action=stop` (or an
/// orchestrator exit) sends SIGTERM. #49.
fn install_shutdown_signal() -> CancellationToken {
    let token = CancellationToken::new();
    let tripped = token.clone();
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            match signal(SignalKind::terminate()) {
                Ok(mut term) => {
                    tokio::select! {
                        _ = term.recv() => {
                            tracing::info!("broker-agent: SIGTERM received — draining in-flight work before exit");
                        }
                        r = tokio::signal::ctrl_c() => {
                            if r.is_ok() {
                                tracing::info!("broker-agent: ctrl-c received — draining in-flight work before exit");
                            }
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(
                        "broker-agent: failed to install SIGTERM handler ({e}); falling back to ctrl-c only"
                    );
                    if tokio::signal::ctrl_c().await.is_ok() {
                        tracing::info!(
                            "broker-agent: ctrl-c received — draining in-flight work before exit"
                        );
                    }
                }
            }
        }
        #[cfg(not(unix))]
        {
            if tokio::signal::ctrl_c().await.is_ok() {
                tracing::info!(
                    "broker-agent: ctrl-c received — draining in-flight work before exit"
                );
            }
        }
        tripped.cancel();
    });
    token
}

/// Parameters for `broker-agent serve`.
pub struct BrokerAgentArgs {
    /// Broker WebSocket endpoint, e.g. `ws://broker-host:9600`.
    pub broker: String,
    /// Bearer token presented in the broker handshake.
    pub token: String,
    /// This agent's mailbox key / session id — how the orchestrator addresses it.
    pub id: String,
    /// Optional role/profile label (published in the agent ref).
    pub role: Option<String>,
    /// Optional model `provider:model` (real mode only).
    pub model: Option<String>,
    /// Optional workspace dir for the agent's file tools (real mode only).
    pub workspace: Option<String>,
    /// Use the dependency-free `EchoExecutor` (no LLM) — smoke tests / wiring.
    pub echo: bool,
    /// When set, proxy all MCP tool calls to this orchestrator id over the broker
    /// (host-bound servers run only there) instead of syncing servers directly.
    pub mcp_proxy: Option<String>,
    /// Read a parent-resolved `ProvisionSpec` from stdin instead of self-resolving
    /// from local config — the orchestrator ships the same authoritative bootstrap
    /// a local subprocess worker gets (model/creds/MCP/identity/bus all decided by
    /// the parent). Unifies the deployed-actor bootstrap with the local one.
    pub spec_stdin: bool,
    /// Self-resolve an isolated, permission-enforcing scheduled worker.
    pub scoped_worker: bool,
    /// Like `spec_stdin`, but read the spec from a FILE the orchestrator uploaded
    /// (the delivery a remote deployer uses — it SFTP/scp-uploads the spec next to
    /// the binary rather than piping a TTY'd stdin).
    pub spec_file: Option<String>,
    /// Path to a PEM CA cert to trust for a `wss://` broker with a self-signed
    /// cert, instead of the OS native root store (#48). `None` (the common
    /// case: CA-signed cert, no TLS, or a self-signed cert whose CA is already
    /// in the OS trust store) uses the OS store.
    pub tls_ca_cert: Option<String>,
}

/// The spec owns the bus. CLI trust may supplement an older spec only
/// when it addresses that same broker.
fn resolve_bus(
    spec: Option<&bamboo_subagent::BusEndpoint>,
    endpoint: &str,
    token: &str,
    ca: Option<&str>,
) -> Result<bamboo_subagent::BusEndpoint, String> {
    let mut bus = spec
        .cloned()
        .unwrap_or_else(|| bamboo_subagent::BusEndpoint {
            endpoint: endpoint.to_owned(),
            token: token.to_owned(),
            tls_ca_cert: None,
        });
    if let Some(path) = ca {
        if bus.endpoint != endpoint || bus.tls_ca_cert.as_deref().is_some_and(|p| p != path) {
            return Err("broker-agent: --tls-ca-cert conflicts with provisioned bus".into());
        }
        bus.tls_ca_cert = Some(path.to_owned());
    }
    Ok(bus)
}

/// Connect to the broker and serve until the connection drops or a graceful
/// stop signal (SIGTERM/ctrl_c) has been received and in-flight work drained.
pub async fn run(args: BrokerAgentArgs) -> Result<(), String> {
    run_with_admission(args, None).await
}

pub async fn run_with_admission(
    args: BrokerAgentArgs,
    mode: Option<bamboo_domain::PermissionMode>,
) -> Result<(), String> {
    if mode.is_some() && !args.scoped_worker {
        return Err("paired execution requires a scoped worker".into());
    }
    if args.scoped_worker
        && (!args.broker.starts_with("wss://")
            || args.role.as_deref().is_none_or(|r| r.trim().is_empty())
            || args.workspace.as_deref().is_none_or(|w| {
                !std::path::Path::new(w).is_absolute() || !std::path::Path::new(w).is_dir()
            })
            || args.spec_stdin
            || args.spec_file.is_some()
            || args.echo
            || args.mcp_proxy.is_some())
    {
        return Err("scoped workers require WSS, a role, an absolute checkout directory and local model resolution".into());
    }
    // Graceful stop (#49): SIGTERM/ctrl_c trips this token; the serve loop then
    // stops pulling new work, finishes + replies to the in-flight Ask/Task/Run,
    // and returns — instead of the process dying mid-answer.
    let shutdown = install_shutdown_signal();

    // Parent-shipped bootstrap: read the authoritative ProvisionSpec the
    // orchestrator resolved (identity, bus, model, creds, MCP) — from an uploaded
    // file (remote deploy) or stdin (local). Unifies the deployed-actor path with
    // the local one; no self-resolution from this host's config.
    let piped_spec = if let Some(path) = &args.spec_file {
        let bytes = tokio::fs::read(path)
            .await
            .map_err(|e| format!("broker-agent: read spec file '{path}': {e}"))?;
        Some(
            serde_json::from_slice::<bamboo_subagent::ProvisionSpec>(&bytes)
                .map_err(|e| format!("broker-agent: parse spec file '{path}': {e}"))?,
        )
    } else if args.spec_stdin {
        Some(
            bamboo_subagent::ProvisionSpec::read_from_stdin()
                .await
                .map_err(|e| format!("broker-agent: read ProvisionSpec from stdin: {e}"))?,
        )
    } else {
        None
    };
    let bus = resolve_bus(
        piped_spec.as_ref().and_then(|s| s.bus.as_ref()),
        &args.broker,
        &args.token,
        args.tls_ca_cert.as_deref(),
    )?;
    let tls_config = bamboo_broker::BrokerTarget::new(&bus.endpoint, bus.tls_ca_cert.as_deref())
        .tls_config()
        .await
        .map_err(|e| format!("broker-agent: {e}"))?
        .map(Arc::new);

    if let Some(mut spec) = piped_spec {
        if spec.storage_dir.is_none() {
            spec.storage_dir = Some(
                crate::subagent_worker::default_worker_storage_dir(
                    spec.workspace.as_deref(),
                    &spec.identity.child_id,
                )
                .await
                .to_string_lossy()
                .to_string(),
            );
        }
        let provisioned_permission = spec.capabilities.permission_resolution()?;
        let me = AgentRef {
            session_id: spec.identity.child_id.clone(),
            role: Some(spec.identity.role.clone()),
        };
        // The worker-side proxy uses this same trust only for the same broker.
        let endpoint = bus.endpoint.clone();
        let token = bus.token.clone();
        spec.bus = Some(bus);
        tracing::info!(id = %me.session_id, broker = %endpoint, "broker-agent serving from piped spec");
        let executor: Arc<dyn bamboo_subagent::ChildExecutor> = match spec.executor {
            ExecutorSpec::Echo => Arc::new(EchoExecutor),
            ExecutorSpec::ClaudeCode {
                ref binary,
                ref model,
                ref permission_mode,
                ref inherit_user_config,
                ref forward_env,
            } => Arc::new(
                crate::acp_worker::ClaudeProfile::new(
                    binary.clone(),
                    model.clone(),
                    permission_mode.clone(),
                    spec.workspace.clone(),
                    Some(crate::acp_worker::resolve_claude_code_state_dir(
                        &spec.storage_dir,
                        &spec.identity.child_id,
                    )),
                    inherit_user_config.unwrap_or(false),
                    forward_env.clone().unwrap_or_default(),
                )
                .with_provisioned_permission_resolution(provisioned_permission)
                .with_provisioned_tool_policy(
                    spec.disabled_tools.clone().unwrap_or_default(),
                    spec.capabilities.read_only_enforced(),
                ),
            ),
            ExecutorSpec::Codex {
                ref binary,
                ref model,
                ref mode,
                ref sandbox,
                ref inherit_user_config,
                ref auth_mode,
                ref base_url,
                ref wire_api,
                ref provider_key_ref,
                ref forward_env,
                ref approval_policy,
                ref network_access,
                ref allow_danger_bypass,
                ref permission_profile,
                ref workspace_owned,
            } => {
                let forward_env = forward_env.clone().unwrap_or_default();
                let auth = crate::acp_worker::codex::resolve_codex_auth_config(
                    auth_mode.as_deref(),
                    inherit_user_config.unwrap_or(false),
                    base_url.clone(),
                    wire_api.clone(),
                    provider_key_ref.as_deref(),
                    &spec.secrets.provider_credentials,
                    &forward_env,
                )?;
                let state_dir = Some(crate::acp_worker::codex::resolve_codex_state_dir(
                    &spec.storage_dir,
                    &spec.identity.child_id,
                ));
                match mode.as_deref().unwrap_or("exec") {
                    "exec" => {
                        let permissions =
                            crate::acp_worker::codex::resolve_codex_permission_config(
                                sandbox.as_deref(),
                                approval_policy.as_deref(),
                                network_access.unwrap_or(false),
                                allow_danger_bypass.unwrap_or(false),
                                permission_profile.clone(),
                                provisioned_permission.bypass_permissions(),
                                workspace_owned.unwrap_or(false),
                            )?
                            .with_provisioned_permission_resolution(
                                provisioned_permission,
                                spec.identity.child_id.clone(),
                            );
                        Arc::new(
                            crate::acp_worker::codex::CodexProfile::new(
                                binary.clone(),
                                model.clone(),
                                spec.workspace.clone(),
                                state_dir,
                                forward_env,
                                auth,
                                permissions,
                            )
                            .await?,
                        )
                    }
                    "app_server" => {
                        let permissions =
                            crate::acp_worker::codex::resolve_codex_app_server_permission_config(
                                sandbox.as_deref(),
                                approval_policy.as_deref(),
                                network_access.unwrap_or(false),
                                allow_danger_bypass.unwrap_or(false),
                                permission_profile.clone(),
                                provisioned_permission.bypass_permissions(),
                                workspace_owned.unwrap_or(false),
                            )?
                            .with_provisioned_permission_resolution(
                                provisioned_permission,
                                spec.identity.child_id.clone(),
                            );
                        Arc::new(
                            crate::acp_worker::codex::CodexProfile::new(
                                binary.clone(),
                                model.clone(),
                                spec.workspace.clone(),
                                state_dir,
                                forward_env,
                                auth,
                                permissions,
                            )
                            .await?,
                        )
                    }
                    other => {
                        return Err(format!(
                            "unknown Codex mode '{other}'; expected exec or app_server"
                        ))
                    }
                }
            }
            _ => Arc::new(BambooRuntimeExecutor::build(&spec).await?),
        };
        return bamboo_broker::serve_executor_full(
            &endpoint, me, &token, executor, shutdown, tls_config,
        )
        .await
        .map_err(|e| format!("broker-agent (spec) failed: {e}"));
    }

    // Legacy self-resolve path: build the spec from local config + CLI args.
    let me = AgentRef {
        session_id: args.id.clone(),
        role: args.role.clone(),
    };
    tracing::info!(id = %args.id, broker = %args.broker, echo = args.echo, "broker-agent connecting");

    if args.echo {
        return bamboo_broker::serve_executor_full(
            &args.broker,
            me,
            &args.token,
            Arc::new(EchoExecutor),
            shutdown,
            tls_config,
        )
        .await
        .map_err(|e| format!("broker-agent (echo) failed: {e}"));
    }

    let mut spec = build_spec(&args)?;
    spec.bus = Some(bus);
    let isolated = args
        .scoped_worker
        .then(|| std::env::var_os("BAMBOO_WORKER_ISOLATED_CHECKOUT"))
        .flatten();
    let isolated = isolated
        .as_deref()
        .map(|mode| {
            mode.to_str()
                .ok_or("invalid BAMBOO_WORKER_ISOLATED_CHECKOUT")
        })
        .transpose()?;
    let executor: Arc<dyn bamboo_subagent::ChildExecutor> = match (mode, isolated) {
        (Some(mode), None) => Arc::new(paired::build(spec, mode).await?),
        (None, Some("1")) => {
            Arc::new(BambooRuntimeExecutor::build_with_checkout_cache(spec).await?)
        }
        (None, Some("projects")) => {
            let unscoped = BambooRuntimeExecutor::build(&spec).await?;
            let mut project = spec;
            project.storage_dir = Some(
                std::path::Path::new(&project.fabric_dir)
                    .join("isolated-projects-v1")
                    .to_string_lossy()
                    .into_owned(),
            );
            Arc::new(ProjectExecutor {
                unscoped,
                isolated: BambooRuntimeExecutor::build_with_checkout_cache(project).await?,
            })
        }
        (None, None | Some("0")) => Arc::new(BambooRuntimeExecutor::build(&spec).await?),
        _ => return Err("unsupported BAMBOO_WORKER_ISOLATED_CHECKOUT".into()),
    };
    let admission = mode.map(|mode| {
        let (subscribed, ready) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            if ready.await.is_ok() {
                println!("BAMBOO_PAIRED_SUBSCRIBED");
            }
        });
        bamboo_broker::PairedAdmission { mode, subscribed }
    });
    bamboo_broker::serve_with_admission(
        &args.broker,
        me,
        &args.token,
        executor,
        shutdown,
        tls_config,
        None,
        admission,
    )
    .await
    .map(|_| ())
    .map_err(|e| format!("broker-agent failed: {e}"))
}

/// Existing unscoped mailboxes keep their fixed workspace. A project run
/// cannot retry against that executor if its isolated checkout fails.
struct ProjectExecutor {
    unscoped: BambooRuntimeExecutor,
    isolated: BambooRuntimeExecutor,
}

#[async_trait::async_trait]
impl bamboo_subagent::ChildExecutor for ProjectExecutor {
    fn supports_environment_lease_v1(&self) -> bool {
        true
    }
    fn requires_contiguous_events(&self) -> bool {
        self.unscoped.requires_contiguous_events() || self.isolated.requires_contiguous_events()
    }
    async fn run(
        &self,
        run: bamboo_subagent::proto::RunSpec,
        events: bamboo_subagent::EventSink,
        steer: bamboo_subagent::SteerInbox,
        cancel: CancellationToken,
    ) -> bamboo_subagent::ChildOutcome {
        let executor = if run.project_id.is_some() {
            &self.isolated
        } else {
            &self.unscoped
        };
        executor.run(run, events, steer, cancel).await
    }
}

/// Build a `ProvisionSpec` from the local config + CLI args — the standalone
/// counterpart to the spec a subprocess worker is handed over stdin by a parent.
fn build_spec(args: &BrokerAgentArgs) -> Result<ProvisionSpec, String> {
    let config = bamboo_config::Config::new();
    let credentials =
        bamboo_engine::external_agents::runtime::extract_provider_credentials(&config);
    if credentials.is_empty() {
        return Err(
            "no provider credentials in local config (configure a provider, or use --echo)".into(),
        );
    }

    let mut spec = ProvisionSpec::new(
        ChildIdentity {
            child_id: args.id.clone(),
            parent_id: None,
            project_key: None,
            role: args
                .role
                .clone()
                .unwrap_or_else(|| "general-purpose".into()),
            depth: 0,
        },
        ExecutorSpec::BambooRuntime,
        // #217: the persistent data-dir subagents home, not `env::temp_dir()`.
        bamboo_config::paths::subagents_dir()
            .join("broker-agents")
            .join(&args.id)
            .to_string_lossy()
            .into_owned(),
    );
    // Model precedence: explicit --model > config defaults.sub_agent > defaults.chat.
    // A deployed worker given no --model must still inherit the configured default,
    // otherwise its AgentLoopConfig has no model_name and every LLM call fails.
    let explicit_model = match args.model.as_deref() {
        Some(raw) => parse_model(raw)?,
        None => None,
    };
    spec.model = explicit_model.or_else(|| {
        config.defaults.as_ref().and_then(|defaults| {
            defaults
                .sub_agent
                .as_ref()
                .or(Some(&defaults.chat))
                .map(|r| ModelRefSpec {
                    provider: r.provider.clone(),
                    model: r.model.clone(),
                })
        })
    });
    spec.workspace = args.workspace.clone();
    spec.secrets.provider_credentials = credentials;

    if args.scoped_worker {
        let model = spec
            .model
            .as_ref()
            .filter(|m| !m.provider.trim().is_empty() && !m.model.trim().is_empty())
            .ok_or("scoped worker requires a local provider and model")?;
        spec.secrets
            .provider_credentials
            .retain(|c| c.provider == model.provider);
        if spec.secrets.provider_credentials.len() != 1 {
            return Err("scoped worker requires the selected local model provider".into());
        }
        // The pool serves direct Children of the Host root. A standalone
        // mailbox has depth zero and fails the activation lineage check.
        spec.identity.depth = 1;
        // Do not inherit unrelated local MCP connections or user skills.
        spec.capabilities.enforce_permissions = true;
        spec.capabilities.child_creation_identity = true;
        return Ok(spec);
    }

    // Sync the orchestrator's capabilities so the deployed worker matches its
    // toolset: the portable (URL-based) MCP servers + the user skills dir. This
    // reads THIS host's config — the same machine for a local deploy, or a
    // mounted bamboo home for Docker. (Host-bound stdio MCP is excluded here;
    // P2 will proxy it over the broker.)
    // MCP: proxy to the orchestrator (covers ALL MCP, incl. host-bound stdio)
    // when configured; otherwise sync the portable (URL) subset for direct use.
    if let Some(orchestrator) = &args.mcp_proxy {
        spec.capabilities.mcp_proxy = Some(bamboo_subagent::McpProxyConfig {
            orchestrator: orchestrator.clone(),
            endpoint: args.broker.clone(),
            token: args.token.clone(),
        });
    } else {
        let portable = portable_mcp(&config.mcp);
        if !portable.servers.is_empty() {
            spec.capabilities.mcp = serde_json::to_value(&portable).ok();
        }
    }
    let skills_dir = bamboo_config::paths::resolve_bamboo_dir().join("skills");
    if skills_dir.is_dir() {
        spec.capabilities.skills_dir = Some(skills_dir.to_string_lossy().into_owned());
    }

    // #73: a deployed broker-agent is definitionally unattended — no interactive
    // human to answer approvals. Mark it so that IF gating is ever enabled for
    // it, its (and its sub-agents') gated actions are model-reviewed locally
    // rather than hard-denied (host=None, reviewer=None).
    spec.capabilities.no_human_approver = true;

    // DELIBERATE DIVERGENCE (audited): unlike the actor child runner — which
    // hard-sets `enforce_permissions = true` because it owns the per-run
    // ApprovalProxy bridge — this path leaves it `false`. A broker-agent has NO
    // approval-delegation channel over the broker, so a permission gate here
    // would have nowhere to escalate (it would fail-closed and break legitimate
    // dangerous-but-needed ops). Flipping this on REQUIRES first wiring
    // approval-delegation over the broker; until then this is the intentional
    // (trusted-infra) posture, not an oversight.
    // spec.capabilities.enforce_permissions stays false — see provision.rs.

    Ok(spec)
}

/// The portable (URL-based: Streamable HTTP) enabled MCP servers — the ones
/// a worker can connect to directly wherever it runs. Host-bound `stdio` servers
/// (a local binary, e.g. nova) are excluded; P2 proxies those over the broker.
fn portable_mcp(
    mcp: &bamboo_domain::mcp_config::McpConfig,
) -> bamboo_domain::mcp_config::McpConfig {
    use bamboo_domain::mcp_config::TransportConfig;
    let servers = mcp
        .servers
        .iter()
        .filter(|s| s.enabled && !matches!(s.transport, TransportConfig::Stdio(_)))
        .cloned()
        .collect();
    bamboo_domain::mcp_config::McpConfig {
        version: mcp.version,
        servers,
    }
}

/// Parse `--model provider:model`; a bare value leaves the provider empty
/// (resolved by the runtime against the configured default). Shared grammar
/// (#246): the `provider:model` / bare-model split and malformed-colon
/// validation live in [`crate::model_spec`], same as `-p -m` and
/// `actor run|serve -m`.
fn parse_model(s: &str) -> Result<Option<ModelRefSpec>, String> {
    let parsed = crate::model_spec::parse_model_spec(s).map_err(|e| format!("--model {e}"))?;
    Ok(parsed.map(|p| ModelRefSpec {
        provider: p.provider.unwrap_or_default(),
        model: p.model,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn broker_ca_respects_authoritative_spec_and_legacy_cli() {
        let url = "wss://broker:9600";
        let old: bamboo_subagent::BusEndpoint =
            serde_json::from_value(serde_json::json!({"endpoint":url,"token":"spec"})).unwrap();
        let ca = Some("/node/root.pem");
        let bus = resolve_bus(Some(&old), url, "cli", ca).unwrap();
        assert_eq!(bus.token, "spec");
        assert_eq!(bus.tls_ca_cert.as_deref(), ca);
        assert_eq!(resolve_bus(Some(&bus), url, "cli", None).unwrap(), bus);
        assert_eq!(resolve_bus(Some(&bus), url, "cli", ca).unwrap(), bus);
        assert!(resolve_bus(Some(&old), "wss://other", "cli", ca).is_err());
        assert!(resolve_bus(Some(&bus), url, "cli", Some("different")).is_err());
    }

    #[test]
    fn parse_model_handles_provider_pair_and_bare() {
        assert_eq!(
            parse_model("anthropic:claude-sonnet-4-6").unwrap(),
            Some(ModelRefSpec {
                provider: "anthropic".into(),
                model: "claude-sonnet-4-6".into()
            })
        );
        assert_eq!(
            parse_model("gpt-5").unwrap(),
            Some(ModelRefSpec {
                provider: String::new(),
                model: "gpt-5".into()
            })
        );
        assert_eq!(parse_model("   ").unwrap(), None);
    }

    /// A malformed `provider:` (empty half) is rejected — previously this
    /// silently produced a bogus empty-provider or empty-model spec; now it
    /// fails fast like `-p -m` / `actor run -m` already do (#246).
    #[test]
    fn parse_model_rejects_malformed_colon() {
        assert!(parse_model("openai:").is_err());
        assert!(parse_model(":gpt-4o").is_err());
    }

    #[test]
    fn portable_mcp_keeps_url_servers_drops_stdio_and_disabled() {
        // The security-relevant filter: never sync host-bound stdio servers (a
        // local binary) to a worker; keep only enabled URL-based servers.
        let mcp: bamboo_domain::mcp_config::McpConfig = serde_json::from_value(serde_json::json!({
            "version": 1,
            "servers": [
                { "id": "web",  "enabled": true,  "transport": { "type": "streamable_http", "url": "https://w/mcp" } },
                { "id": "nova", "enabled": true,  "transport": { "type": "stdio", "command": "nova" } },
                { "id": "off",  "enabled": false, "transport": { "type": "streamable_http", "url": "https://o/mcp" } },
            ]
        }))
        .expect("mcp config deserializes");

        let portable = portable_mcp(&mcp);
        let ids: Vec<_> = portable.servers.iter().map(|s| s.id.clone()).collect();
        assert_eq!(ids, vec!["web"]); // stdio (nova) and disabled (off) dropped
    }
}
