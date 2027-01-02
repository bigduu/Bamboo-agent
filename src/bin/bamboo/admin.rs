//! Convert parsed subcommands to their typed client calls. Keep error
//! printing and telemetry shutdown at the shared dispatch boundary.
use super::*;
use bamboo_agent::{admin_cli, plugin_cli, read_cli};

impl SessionCommands {
    pub(super) async fn run(self) -> anyhow::Result<()> {
        match self {
            Self::Output {
                session_id,
                session_created_at,
                run_id,
                conn,
            } => admin_cli::session_output(conn, &session_id, &session_created_at, &run_id).await,
            Self::Show {
                session_id,
                json,
                conn,
            } => admin_cli::session_show(conn, &session_id, json).await,
            Self::Delete {
                session_id,
                yes,
                conn,
            } => admin_cli::session_delete(conn, &session_id, yes).await,
        }
    }
}

impl SchedulesCommands {
    pub(super) async fn run(self) -> anyhow::Result<()> {
        match self {
            Self::List { json, conn } => admin_cli::schedules_list(conn, json).await,
            Self::Show {
                schedule_id,
                json,
                conn,
            } => admin_cli::schedules_show(conn, &schedule_id, json).await,
            Self::Create { args, conn } => admin_cli::schedules_create(conn, args).await,
            Self::Delete {
                schedule_id,
                yes,
                conn,
            } => admin_cli::schedules_delete(conn, &schedule_id, yes).await,
            Self::Run { schedule_id, conn } => admin_cli::schedules_run(conn, &schedule_id).await,
            Self::Runs {
                schedule_id,
                json,
                conn,
            } => admin_cli::schedules_runs(conn, &schedule_id, json).await,
        }
    }
}

impl McpCommands {
    pub(super) async fn run(self) -> anyhow::Result<()> {
        match self {
            // Offline read (no server) — unchanged.
            Self::List { data_dir } => read_cli::mcp_list(data_dir).await,
            // Server-backed verbs over the /api/v1/mcp routes.
            Self::Status { conn, json } => admin_cli::mcp_status(conn, json).await,
            Self::Connect { name, conn } => admin_cli::mcp_connect(conn, &name).await,
            Self::Disconnect { name, conn } => admin_cli::mcp_disconnect(conn, &name).await,
            Self::Refresh { name, conn } => admin_cli::mcp_refresh(conn, name.as_deref()).await,
            Self::Tools { name, conn, json } => {
                admin_cli::mcp_tools(conn, name.as_deref(), json).await
            }
            Self::Add { json, conn } => admin_cli::mcp_add(conn, &json).await,
            Self::Remove { name, yes, conn } => admin_cli::mcp_remove(conn, &name, yes).await,
        }
    }
}

impl PluginCommands {
    pub(super) async fn run(self) -> anyhow::Result<()> {
        match self {
            Self::Retained { data_dir, json } => {
                let data = data_dir.unwrap_or_else(bamboo_config::paths::resolve_bamboo_dir);
                bamboo_agent::plugin_cli::retained(&data, json)
            }
            Self::Install {
                source,
                sha256,
                allow_unverified,
                allow_untrusted_host,
                allow_unsigned,
                insecure,
                conn,
            } => {
                plugin_cli::install(
                    conn,
                    &source,
                    sha256.as_deref(),
                    allow_unverified,
                    allow_untrusted_host,
                    allow_unsigned,
                    insecure,
                )
                .await
            }
            Self::List { conn, json } => plugin_cli::list(conn, json).await,
            Self::Remove { id, yes, conn } => plugin_cli::remove(conn, &id, yes).await,
            Self::Update {
                id,
                source,
                sha256,
                allow_unverified,
                allow_untrusted_host,
                allow_unsigned,
                insecure,
                conn,
            } => {
                plugin_cli::update(
                    conn,
                    &id,
                    &source,
                    sha256.as_deref(),
                    allow_unverified,
                    allow_untrusted_host,
                    allow_unsigned,
                    insecure,
                )
                .await
            }
        }
    }
}
