use actix_web::web;

use crate::handlers::{command, settings, skill, tools, workflow_runs, workspace};

/// Register the permanent `/v1` alias for the shared subset of `/api/v1`.
pub fn bamboo_v1_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(super::native_scope("/v1", shared_v1_routes));
}

pub(super) fn shared_v1_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(settings::config_share_routes())
        .service(settings::masking_preview_route())
        .service(crate::server::tailscale::routes())
        .route("/commands", web::get().to(command::list_commands))
        .route(
            "/commands/{command_type}/{id}",
            web::get().to(command::get_command),
        )
        .configure(workflow_routes)
        .configure(setup_and_config_routes)
        .configure(magpie_routes)
        .configure(config_section_routes)
        .configure(permission_routes)
        .route(
            "/bamboo/settings/reload",
            web::post().to(settings::reload_provider_config),
        )
        .route("/bamboo/tools", web::get().to(settings::get_bamboo_tools))
        .route("/bamboo/env-vars", web::get().to(settings::list_env_vars))
        .route("/bamboo/env-vars", web::post().to(settings::upsert_env_var))
        .route(
            "/bamboo/env-vars/replace",
            web::post().to(settings::replace_env_vars),
        )
        .route(
            "/bamboo/env-vars/{name}",
            web::delete().to(settings::delete_env_var),
        )
        .configure(skill_routes)
        .configure(tools::config)
        .configure(workspace::config)
        .configure(provider_routes)
        .configure(cluster_routes);
}

fn workflow_routes(cfg: &mut web::ServiceConfig) {
    const WORKFLOW_RUNS: &str = "/sessions/{session_id}/workflow-runs";
    const WORKFLOW: &str = "/bamboo/workflows/{name}";
    cfg.route(
        "/bamboo/workflow-definitions/validate",
        web::post().to(settings::validate_workflow_definition),
    )
    .route(
        "/bamboo/workflow-definitions",
        web::post().to(settings::create_workflow_definition),
    )
    .route(
        "/bamboo/workflow-definitions/{workflow_id}",
        web::get().to(settings::get_workflow_definition),
    )
    .route(
        "/bamboo/workflow-definitions/{workflow_id}",
        web::put().to(settings::update_workflow_definition),
    )
    .route(
        "/bamboo/workflow-catalog",
        web::get().to(settings::list_workflow_catalog),
    )
    .route(
        "/bamboo/workflow-catalog/{workflow_id}/migrate",
        web::post().to(settings::migrate_workflow),
    )
    .route(
        "/bamboo/workflow-catalog/{workflow_id}/clone",
        web::post().to(settings::clone_workflow),
    )
    .route(
        "/sessions/{session_id}/workflow-proposals",
        web::post().to(settings::start_workflow_proposal),
    )
    .route(
        "/sessions/{session_id}/workflow-proposals/{run_id}",
        web::get().to(settings::get_workflow_proposal),
    )
    .route(WORKFLOW_RUNS, web::post().to(workflow_runs::start))
    .route(WORKFLOW_RUNS, web::get().to(workflow_runs::list))
    .route(
        "/sessions/{session_id}/workflow-runs/{run_id}",
        web::get().to(workflow_runs::get),
    )
    .route(
        "/sessions/{session_id}/workflow-runs/{run_id}/events",
        web::get().to(workflow_runs::events),
    )
    .route(
        "/sessions/{session_id}/workflow-runs/{run_id}/cancel",
        web::post().to(workflow_runs::cancel),
    )
    .route(
        "/sessions/{session_id}/workflow-runs/{run_id}/restart",
        web::post().to(workflow_runs::restart),
    )
    .route(
        "/sessions/{session_id}/workflow-runs/{run_id}/continue",
        web::post().to(workflow_runs::continue_completed_prefix),
    )
    .route("/bamboo/workflows", web::get().to(settings::list_workflows))
    .route(WORKFLOW, web::get().to(settings::get_workflow))
    .route("/bamboo/workflows", web::post().to(settings::save_workflow))
    .route(WORKFLOW, web::delete().to(settings::delete_workflow));
}

fn setup_and_config_routes(cfg: &mut web::ServiceConfig) {
    cfg.route(
        "/bamboo/setup/status",
        web::get().to(settings::get_setup_status),
    )
    .route(
        "/bamboo/setup/complete",
        web::post().to(settings::mark_setup_complete),
    )
    .route(
        "/bamboo/setup/incomplete",
        web::post().to(settings::mark_setup_incomplete),
    )
    .route("/bamboo/config", web::get().to(settings::get_bamboo_config))
    .route(
        "/bamboo/config",
        web::post().to(settings::set_bamboo_config),
    )
    .route(
        "/bamboo/access/status",
        web::get().to(settings::get_access_status),
    )
    .route(
        "/bamboo/access/verify",
        web::post().to(settings::verify_access_password),
    )
    .route(
        "/bamboo/access/password",
        web::post().to(settings::update_access_password),
    )
    .route(
        "/bamboo/model-limits/defaults",
        web::get().to(settings::get_model_limit_defaults),
    )
    .route(
        "/bamboo/model-limits/effective",
        web::post().to(settings::resolve_model_limit_windows),
    )
    .route(
        "/bamboo/config/validate",
        web::post().to(settings::validate_bamboo_config_patch),
    )
    .route(
        "/bamboo/config/codex/detect",
        web::post().to(settings::detect_codex_cli),
    )
    .route(
        "/bamboo/hooks/test",
        web::post().to(settings::test_lifecycle_hook),
    )
    .route(
        "/bamboo/config/reset",
        web::post().to(settings::reset_bamboo_config),
    )
    .route(
        "/bamboo/config/recovery-status",
        web::get().to(settings::get_config_recovery_status),
    )
    .route(
        "/bamboo/config/recovery/confirm",
        web::post().to(settings::confirm_config_recovery),
    )
    .route(
        "/bamboo/config/live-health",
        web::get().to(settings::get_live_config_health),
    )
    .route(
        "/bamboo/config/provider-settings",
        web::get().to(settings::get_provider_settings_section),
    )
    .route(
        "/bamboo/config/provider-settings",
        web::put().to(settings::put_provider_settings_section),
    );
}

fn magpie_routes(cfg: &mut web::ServiceConfig) {
    cfg.route(
        "/bamboo/settings/magpie/handoff",
        web::get().to(settings::get_magpie_handoff),
    )
    .route(
        "/bamboo/settings/magpie/handoff/apply",
        web::post().to(settings::apply_magpie_handoff),
    )
    .route(
        "/bamboo/settings/magpie/handoff/disconnect",
        web::post().to(settings::disconnect_magpie_handoff),
    )
    .route(
        "/bamboo/settings/magpie/bound",
        web::get().to(settings::get_bound_magpie_capability),
    )
    .route(
        "/bamboo/settings/magpie/bound/connect",
        web::post().to(settings::connect_bound_magpie_provider),
    )
    .route(
        "/bamboo/settings/magpie/bound/disconnect",
        web::post().to(settings::disconnect_bound_magpie_provider),
    )
    .route(
        "/bamboo/settings/magpie/connect",
        web::post().to(settings::connect_magpie_provider),
    )
    .route(
        "/bamboo/settings/magpie/disconnect",
        web::post().to(settings::disconnect_magpie_provider),
    );
}

fn config_section_routes(cfg: &mut web::ServiceConfig) {
    const PROVIDERS: &str = "/bamboo/config/sections/providers";
    const MCP: &str = "/bamboo/config/sections/mcp";
    const SECTION: &str = "/bamboo/config/sections/{section}";
    const CREDENTIAL: &str = "/bamboo/config/credentials/{credential_ref}";
    const CONNECT: &str = "/bamboo/config/connect";
    const MASKING: &str = "/bamboo/keyword-masking";
    cfg.route(PROVIDERS, web::get().to(settings::get_provider_section))
        .route(PROVIDERS, web::put().to(settings::put_provider_section))
        .route(MCP, web::get().to(settings::get_mcp_section))
        .route(MCP, web::put().to(settings::put_mcp_section))
        .route(SECTION, web::get().to(settings::get_typed_section))
        .route(SECTION, web::put().to(settings::put_typed_section))
        .route(SECTION, web::patch().to(settings::patch_typed_section))
        .route(
            "/bamboo/config/sections/{section}/reset",
            web::post().to(settings::reset_typed_section),
        )
        .route(
            "/bamboo/config/credentials",
            web::get().to(settings::list_credentials),
        )
        .route(CREDENTIAL, web::get().to(settings::get_credential_status))
        .route(CREDENTIAL, web::put().to(settings::replace_credential))
        .route(
            "/bamboo/config/credentials/{credential_ref}/clear",
            web::post().to(settings::clear_credential),
        )
        .route(
            "/bamboo/config/notifications",
            web::get().to(settings::get_notification_config),
        )
        .route(
            "/bamboo/config/notifications",
            web::put().to(settings::put_notification_config),
        )
        .route(CONNECT, web::get().to(settings::get_connect_config))
        .route(CONNECT, web::put().to(settings::put_connect_config))
        .route(
            "/bamboo/proxy-auth",
            web::post().to(settings::set_proxy_auth),
        )
        .route(
            "/bamboo/proxy-auth/status",
            web::get().to(settings::get_proxy_auth_status),
        )
        .route(MASKING, web::get().to(settings::get_keyword_masking_config))
        .route(
            MASKING,
            web::post().to(settings::update_keyword_masking_config),
        )
        .route(
            "/bamboo/keyword-masking/validate",
            web::post().to(settings::validate_keyword_entries),
        );
}

fn skill_routes(cfg: &mut web::ServiceConfig) {
    cfg.route(
        "/bamboo/skills/local-install-target",
        web::get().to(skill::get_local_install_target),
    )
    .configure(skill::config);
}

fn provider_routes(cfg: &mut web::ServiceConfig) {
    const INSTANCES: &str = "/bamboo/settings/provider-instances";
    const INSTANCE: &str = "/bamboo/settings/provider-instances/{instance_id}";
    cfg.route(
        "/bamboo/provider-catalog",
        web::get().to(settings::get_provider_catalog),
    )
    .route(
        "/bamboo/provider-catalog/fetch-models",
        web::post().to(settings::fetch_catalog_models),
    )
    .route(INSTANCES, web::get().to(settings::list_provider_instances))
    .route(
        INSTANCES,
        web::post().to(settings::create_provider_instance_route),
    )
    .route(
        "/bamboo/settings/provider-instances/operations/{operation_id}",
        web::get().to(settings::get_provider_create_operation),
    )
    .route(INSTANCE, web::put().to(settings::update_provider_instance))
    .route(
        INSTANCE,
        web::delete().to(settings::delete_provider_instance),
    )
    .route(
        "/bamboo/settings/provider-instances/{instance_id}/probe",
        web::post().to(settings::probe_provider_model),
    )
    .route(
        "/bamboo/settings/provider-instances/default",
        web::post().to(settings::set_default_provider_instance),
    );
}

fn cluster_routes(cfg: &mut web::ServiceConfig) {
    const NODES: &str = "/bamboo/settings/nodes";
    const NODE: &str = "/bamboo/settings/nodes/{id}";
    const CLUSTER: &str = "/bamboo/settings/clusters/{name}";
    cfg.route(
        "/bamboo/settings/pairing",
        web::get().to(crate::pairing::status),
    )
    .route(
        "/bamboo/settings/pairing/{action}",
        web::post().to(crate::pairing::action),
    )
    .route(
        "/bamboo/settings/placement-decision",
        web::get().to(settings::pool_decision),
    )
    .route(NODES, web::get().to(settings::list_nodes))
    .route(NODES, web::post().to(settings::create_node))
    .route(NODE, web::get().to(settings::get_node))
    .route(NODE, web::put().to(settings::update_node))
    .route(NODE, web::delete().to(settings::delete_node))
    .route(
        "/bamboo/settings/nodes/{id}/test",
        web::post().to(settings::node_test),
    )
    .route(
        "/bamboo/settings/nodes/{id}/deploy",
        web::post().to(settings::node_deploy),
    )
    .route(
        "/bamboo/settings/nodes/{id}/stop",
        web::post().to(settings::node_stop),
    )
    .route(
        "/bamboo/settings/nodes/{id}/status",
        web::get().to(settings::node_status),
    )
    .route(
        "/bamboo/settings/nodes/{id}/logs",
        web::get().to(settings::node_logs),
    )
    .route(
        "/bamboo/settings/clusters",
        web::post().to(settings::create_cluster),
    )
    .route(CLUSTER, web::put().to(settings::update_cluster))
    .route(CLUSTER, web::delete().to(settings::delete_cluster));
}

fn permission_routes(cfg: &mut web::ServiceConfig) {
    const ASK_RULES: &str = "/bamboo/permission/ask-rules";
    const RULE: &str = "/bamboo/permission/rules/{rule_id}";
    cfg.route(ASK_RULES, web::get().to(settings::get_permission_ask_rules))
        .route(
            ASK_RULES,
            web::put().to(settings::update_permission_ask_rules),
        )
        .route(
            "/bamboo/permission/default-session-mode",
            web::get().to(settings::get_default_session_permission_mode),
        )
        .route(
            "/bamboo/permission/default-session-mode",
            web::put().to(settings::update_default_session_permission_mode),
        )
        .route(
            "/bamboo/permission/supervisor-handoff",
            web::put().to(settings::update_supervisor_approval_handoff),
        );

    for path in ["/bamboo/permission/policy", "/bamboo/permission/rules"] {
        cfg.route(path, web::get().to(settings::get_permission_policy));
    }
    cfg.route(
        "/bamboo/permission/rules",
        web::post().to(settings::create_permission_rule),
    )
    .route(RULE, web::put().to(settings::update_permission_rule))
    .route(RULE, web::delete().to(settings::delete_permission_rule))
    .route(
        "/bamboo/permission/diagnose",
        web::post().to(settings::diagnose_permission),
    );
}
