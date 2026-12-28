use actix_web::{
    dev::HttpServiceFactory,
    web::{self, delete, get, patch, post, put},
};

use crate::handlers::{command, settings, skill, tools, workflow_runs, workspace};

/// Builds the full Bamboo internal route table (commands / settings / skills /
/// tools / workspace / provider-catalog / provider-instances /
/// cluster-fabric) as a set of routes relative to whatever scope mounts them —
/// this factory adds NO path prefix and NO middleware wrap of its own.
///
/// Nested TWICE (#251 finding 1):
///   - inside `routes::agent::agent_routes`'s single `/api/v1` scope (the
///     canonical mount — see that function's `.service(bamboo_v1::bamboo_relative_routes())`
///     call), so it inherits that scope's prefix AND its
///     `enforce_access_password_middleware` wrap;
///   - inside [`bamboo_v1_routes`]'s own `/v1` scope below, as a permanent
///     back-compat alias for existing clients (Lotus, bamboo CLI/SDK, magpie)
///     that still call bare `/v1/*`.
///
/// Deliberately NOT a second top-level `Scope("/api/v1")`: actix-web routes a
/// request to the FIRST registered `Scope` whose prefix matches and then hands
/// it the whole sub-tree — an unmatched path inside that scope 404s directly,
/// it does not fall through to try a sibling scope with an identical prefix.
/// Two competing `Scope("/api/v1")` registrations would therefore silently
/// shadow one other (this exact bug was caught by
/// `routes::tests::bamboo_v1_routes_resolve_under_both_canonical_and_legacy_prefix`
/// during development). Nesting inside the ONE scope `agent_routes` already
/// owns is the only pattern that works here.
pub(crate) fn bamboo_relative_routes() -> impl HttpServiceFactory {
    web::scope("")
        .service(settings::config_share_routes())
        .service(settings::masking_preview_route())
        .service(crate::server::tailscale::routes())
        // Command routes
        .route("/commands", get().to(command::list_commands))
        .route(
            "/commands/{command_type}/{id}",
            get().to(command::get_command),
        )
        // Settings routes
        .route(
            "/bamboo/workflow-definitions/validate",
            post().to(settings::validate_workflow_definition),
        )
        .route(
            "/bamboo/workflow-definitions",
            post().to(settings::create_workflow_definition),
        )
        .route(
            "/bamboo/workflow-definitions/{workflow_id}",
            get().to(settings::get_workflow_definition),
        )
        .route(
            "/bamboo/workflow-definitions/{workflow_id}",
            put().to(settings::update_workflow_definition),
        )
        .route(
            "/bamboo/workflow-catalog",
            get().to(settings::list_workflow_catalog),
        )
        .route(
            "/bamboo/workflow-catalog/{workflow_id}/migrate",
            post().to(settings::migrate_workflow),
        )
        .route(
            "/bamboo/workflow-catalog/{workflow_id}/clone",
            post().to(settings::clone_workflow),
        )
        .route(
            "/sessions/{session_id}/workflow-proposals",
            post().to(settings::start_workflow_proposal),
        )
        .route(
            "/sessions/{session_id}/workflow-proposals/{run_id}",
            get().to(settings::get_workflow_proposal),
        )
        .route(
            "/sessions/{session_id}/workflow-runs",
            post().to(workflow_runs::start),
        )
        .route(
            "/sessions/{session_id}/workflow-runs",
            get().to(workflow_runs::list),
        )
        .route(
            "/sessions/{session_id}/workflow-runs/{run_id}",
            get().to(workflow_runs::get),
        )
        .route(
            "/sessions/{session_id}/workflow-runs/{run_id}/events",
            get().to(workflow_runs::events),
        )
        .route(
            "/sessions/{session_id}/workflow-runs/{run_id}/cancel",
            post().to(workflow_runs::cancel),
        )
        .route(
            "/sessions/{session_id}/workflow-runs/{run_id}/restart",
            post().to(workflow_runs::restart),
        )
        .route(
            "/sessions/{session_id}/workflow-runs/{run_id}/continue",
            post().to(workflow_runs::continue_completed_prefix),
        )
        .route("/bamboo/workflows", get().to(settings::list_workflows))
        .route("/bamboo/workflows/{name}", get().to(settings::get_workflow))
        .route("/bamboo/workflows", post().to(settings::save_workflow))
        .route(
            "/bamboo/workflows/{name}",
            delete().to(settings::delete_workflow),
        )
        .route("/bamboo/setup/status", get().to(settings::get_setup_status))
        .route(
            "/bamboo/setup/complete",
            post().to(settings::mark_setup_complete),
        )
        .route(
            "/bamboo/setup/incomplete",
            post().to(settings::mark_setup_incomplete),
        )
        .route("/bamboo/config", get().to(settings::get_bamboo_config))
        .route("/bamboo/config", post().to(settings::set_bamboo_config))
        .route(
            "/bamboo/access/status",
            get().to(settings::get_access_status),
        )
        .route(
            "/bamboo/access/verify",
            post().to(settings::verify_access_password),
        )
        .route(
            "/bamboo/access/password",
            post().to(settings::update_access_password),
        )
        .route(
            "/bamboo/model-limits/defaults",
            get().to(settings::get_model_limit_defaults),
        )
        .route(
            "/bamboo/model-limits/effective",
            post().to(settings::resolve_model_limit_windows),
        )
        .route(
            "/bamboo/config/validate",
            post().to(settings::validate_bamboo_config_patch),
        )
        .route(
            "/bamboo/config/codex/detect",
            post().to(settings::detect_codex_cli),
        )
        .route(
            "/bamboo/hooks/test",
            post().to(settings::test_lifecycle_hook),
        )
        .route(
            "/bamboo/config/reset",
            post().to(settings::reset_bamboo_config),
        )
        .route(
            "/bamboo/config/recovery-status",
            get().to(settings::get_config_recovery_status),
        )
        .route(
            "/bamboo/config/recovery/confirm",
            post().to(settings::confirm_config_recovery),
        )
        .route(
            "/bamboo/config/live-health",
            get().to(settings::get_live_config_health),
        )
        .route(
            "/bamboo/config/provider-settings",
            get().to(settings::get_provider_settings_section),
        )
        .route(
            "/bamboo/config/provider-settings",
            put().to(settings::put_provider_settings_section),
        )
        .route(
            "/bamboo/settings/magpie/handoff",
            get().to(settings::get_magpie_handoff),
        )
        .route(
            "/bamboo/settings/magpie/handoff/apply",
            post().to(settings::apply_magpie_handoff),
        )
        .route(
            "/bamboo/settings/magpie/handoff/disconnect",
            post().to(settings::disconnect_magpie_handoff),
        )
        .route(
            "/bamboo/settings/magpie/bound",
            get().to(settings::get_bound_magpie_capability),
        )
        .route(
            "/bamboo/settings/magpie/bound/connect",
            post().to(settings::connect_bound_magpie_provider),
        )
        .route(
            "/bamboo/settings/magpie/bound/disconnect",
            post().to(settings::disconnect_bound_magpie_provider),
        )
        .route(
            "/bamboo/settings/magpie/connect",
            post().to(settings::connect_magpie_provider),
        )
        .route(
            "/bamboo/settings/magpie/disconnect",
            post().to(settings::disconnect_magpie_provider),
        )
        .route(
            "/bamboo/config/sections/providers",
            get().to(settings::get_provider_section),
        )
        .route(
            "/bamboo/config/sections/providers",
            put().to(settings::put_provider_section),
        )
        .route(
            "/bamboo/config/sections/mcp",
            get().to(settings::get_mcp_section),
        )
        .route(
            "/bamboo/config/sections/mcp",
            put().to(settings::put_mcp_section),
        )
        .route(
            "/bamboo/config/sections/{section}",
            get().to(settings::get_typed_section),
        )
        .route(
            "/bamboo/config/sections/{section}",
            put().to(settings::put_typed_section),
        )
        .route(
            "/bamboo/config/sections/{section}",
            patch().to(settings::patch_typed_section),
        )
        .route(
            "/bamboo/config/sections/{section}/reset",
            post().to(settings::reset_typed_section),
        )
        .route(
            "/bamboo/config/credentials",
            get().to(settings::list_credentials),
        )
        .route(
            "/bamboo/config/credentials/{credential_ref}",
            get().to(settings::get_credential_status),
        )
        .route(
            "/bamboo/config/credentials/{credential_ref}",
            put().to(settings::replace_credential),
        )
        .route(
            "/bamboo/config/credentials/{credential_ref}/clear",
            post().to(settings::clear_credential),
        )
        .route(
            "/bamboo/config/notifications",
            get().to(settings::get_notification_config),
        )
        .route(
            "/bamboo/config/notifications",
            put().to(settings::put_notification_config),
        )
        .route(
            "/bamboo/config/connect",
            get().to(settings::get_connect_config),
        )
        .route(
            "/bamboo/config/connect",
            put().to(settings::put_connect_config),
        )
        .route("/bamboo/proxy-auth", post().to(settings::set_proxy_auth))
        .route(
            "/bamboo/proxy-auth/status",
            get().to(settings::get_proxy_auth_status),
        )
        .route(
            "/bamboo/keyword-masking",
            get().to(settings::get_keyword_masking_config),
        )
        .route(
            "/bamboo/keyword-masking",
            post().to(settings::update_keyword_masking_config),
        )
        .route(
            "/bamboo/keyword-masking/validate",
            post().to(settings::validate_keyword_entries),
        )
        .route(
            "/bamboo/permission/ask-rules",
            get().to(settings::get_permission_ask_rules),
        )
        .route(
            "/bamboo/permission/ask-rules",
            put().to(settings::update_permission_ask_rules),
        )
        .route(
            "/bamboo/permission/default-session-mode",
            get().to(settings::get_default_session_permission_mode),
        )
        .route(
            "/bamboo/permission/default-session-mode",
            put().to(settings::update_default_session_permission_mode),
        )
        .route(
            "/bamboo/permission/supervisor-handoff",
            put().to(settings::update_supervisor_approval_handoff),
        )
        .route(
            "/bamboo/permission/policy",
            get().to(settings::get_permission_policy),
        )
        .route(
            "/bamboo/permission/rules",
            get().to(settings::get_permission_policy),
        )
        .route(
            "/bamboo/permission/rules",
            post().to(settings::create_permission_rule),
        )
        .route(
            "/bamboo/permission/rules/{rule_id}",
            put().to(settings::update_permission_rule),
        )
        .route(
            "/bamboo/permission/rules/{rule_id}",
            delete().to(settings::delete_permission_rule),
        )
        .route(
            "/bamboo/permission/diagnose",
            post().to(settings::diagnose_permission),
        )
        .route(
            "/bamboo/settings/reload",
            post().to(settings::reload_provider_config),
        )
        .route("/bamboo/tools", get().to(settings::get_bamboo_tools))
        // Env vars routes
        .route("/bamboo/env-vars", get().to(settings::list_env_vars))
        .route("/bamboo/env-vars", post().to(settings::upsert_env_var))
        .route(
            "/bamboo/env-vars/replace",
            post().to(settings::replace_env_vars),
        )
        .route(
            "/bamboo/env-vars/{name}",
            delete().to(settings::delete_env_var),
        )
        // Skill routes
        .route(
            "/bamboo/skills/local-install-target",
            get().to(skill::get_local_install_target),
        )
        .route("/skills", get().to(skill::list_skills))
        .route(
            "/skills/reuse-drafts/candidates",
            get().to(skill::list_reuse_draft_candidates),
        )
        .route(
            "/skills/reuse-drafts/candidates/{id}",
            get().to(skill::get_reuse_draft_candidate_preview),
        )
        .route(
            "/skills/available-tools",
            get().to(skill::get_available_tools),
        )
        .route(
            "/skills/filtered-tools",
            get().to(skill::get_filtered_tools),
        )
        .route(
            "/skills/available-workflows",
            get().to(skill::get_available_workflows),
        )
        .route("/skills/{id}", get().to(skill::get_skill))
        // Tools routes
        .route("/tools/execute", post().to(tools::execute_tool))
        // Workspace routes
        .route(
            "/workspace/validate",
            post().to(workspace::validate_workspace),
        )
        .route(
            "/workspace/recent",
            get().to(workspace::get_recent_workspaces),
        )
        .route(
            "/workspace/recent",
            post().to(workspace::add_recent_workspace),
        )
        .route(
            "/workspace/suggestions",
            get().to(workspace::get_workspace_suggestions),
        )
        .route(
            "/workspace/browse-folder",
            post().to(workspace::browse_folder),
        )
        .route(
            "/workspace/files",
            post().to(workspace::list_workspace_files),
        )
        // Copilot auth routes
        // Provider catalog routes
        .route(
            "/bamboo/provider-catalog",
            get().to(settings::get_provider_catalog),
        )
        .route(
            "/bamboo/provider-catalog/fetch-models",
            post().to(settings::fetch_catalog_models),
        )
        // ── Provider Instance CRUD ────────────────────────────────────
        .route(
            "/bamboo/settings/provider-instances",
            get().to(settings::list_provider_instances),
        )
        .route(
            "/bamboo/settings/provider-instances",
            post().to(settings::create_provider_instance_route),
        )
        .route(
            "/bamboo/settings/provider-instances/operations/{operation_id}",
            get().to(settings::get_provider_create_operation),
        )
        .route(
            "/bamboo/settings/provider-instances/{instance_id}",
            put().to(settings::update_provider_instance),
        )
        .route(
            "/bamboo/settings/provider-instances/{instance_id}",
            delete().to(settings::delete_provider_instance),
        )
        .route(
            "/bamboo/settings/provider-instances/{instance_id}/probe",
            post().to(settings::probe_provider_model),
        )
        .route(
            "/bamboo/settings/provider-instances/default",
            post().to(settings::set_default_provider_instance),
        )
        // ── Cluster Fabric: nodes & clusters ──────────────────────────
        .route(
            "/bamboo/settings/placement-decision",
            get().to(settings::pool_decision),
        )
        .route("/bamboo/settings/nodes", get().to(settings::list_nodes))
        .route("/bamboo/settings/nodes", post().to(settings::create_node))
        .route("/bamboo/settings/nodes/{id}", get().to(settings::get_node))
        .route(
            "/bamboo/settings/nodes/{id}",
            put().to(settings::update_node),
        )
        .route(
            "/bamboo/settings/nodes/{id}",
            delete().to(settings::delete_node),
        )
        .route(
            "/bamboo/settings/nodes/{id}/test",
            post().to(settings::node_test),
        )
        .route(
            "/bamboo/settings/nodes/{id}/deploy",
            post().to(settings::node_deploy),
        )
        .route(
            "/bamboo/settings/nodes/{id}/stop",
            post().to(settings::node_stop),
        )
        .route(
            "/bamboo/settings/nodes/{id}/status",
            get().to(settings::node_status),
        )
        .route(
            "/bamboo/settings/nodes/{id}/logs",
            get().to(settings::node_logs),
        )
        .route(
            "/bamboo/settings/clusters",
            post().to(settings::create_cluster),
        )
        .route(
            "/bamboo/settings/clusters/{name}",
            put().to(settings::update_cluster),
        )
        .route(
            "/bamboo/settings/clusters/{name}",
            delete().to(settings::delete_cluster),
        )
}

/// Configure the legacy `/v1/*` alias for Bamboo's internal routes.
///
/// Three native-API prefixes used to coexist (`/api/v1` for the agent surface,
/// bare `/v1` for settings/skills/tools/workspace/cluster, `/v2` for
/// pairing/devices/ws) — pure historical drift for the first two, since both
/// are bamboo's own API and nothing distinguishes them by version or
/// capability. `/api/v1` is now canonical for ALL of bamboo's native REST
/// surface (mounted by `routes::agent::agent_routes`, which nests
/// [`bamboo_relative_routes`] into its own `/api/v1` scope); `/v1` here is
/// kept mounted as a permanent back-compat alias (not scheduled for removal —
/// no deprecation window has been announced to consumers). `/v2` is a
/// distinct, intentionally-versioned newer generation (the WS multiplex +
/// device pairing) and is unaffected by this alias. #251 (finding 1).
///
/// OpenAI-compatible forwarding endpoints live under `/openai/v1/*`.
pub fn bamboo_v1_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(
        web::scope("/v1")
            .wrap(actix_web::middleware::from_fn(
                settings::enforce_access_password_middleware,
            ))
            .service(bamboo_relative_routes()),
    );
}
