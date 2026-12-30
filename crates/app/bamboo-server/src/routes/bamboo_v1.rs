use actix_web::web::{self, delete, get, patch, post, put};

use crate::handlers::{command, settings, skill, tools, workflow_runs, workspace};

/// Register the permanent `/v1` alias for the shared subset of `/api/v1`.
pub fn bamboo_v1_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(super::native_scope("/v1", shared_v1_routes));
}

pub(super) fn shared_v1_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(settings::config_share_routes())
        .service(settings::masking_preview_route())
        .service(crate::server::tailscale::routes())
        .route("/commands", get().to(command::list_commands))
        .route(
            "/commands/{command_type}/{id}",
            get().to(command::get_command),
        )
        .configure(workflow_routes)
        .configure(setup_and_config_routes)
        .configure(magpie_routes)
        .configure(config_section_routes)
        .configure(permission_routes)
        .route(
            "/bamboo/settings/reload",
            post().to(settings::reload_provider_config),
        )
        .route("/bamboo/tools", get().to(settings::get_bamboo_tools))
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
    .route(WORKFLOW_RUNS, post().to(workflow_runs::start))
    .route(WORKFLOW_RUNS, get().to(workflow_runs::list))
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
    .route(WORKFLOW, get().to(settings::get_workflow))
    .route("/bamboo/workflows", post().to(settings::save_workflow))
    .route(WORKFLOW, delete().to(settings::delete_workflow));
}

fn setup_and_config_routes(cfg: &mut web::ServiceConfig) {
    cfg.route("/bamboo/setup/status", get().to(settings::get_setup_status))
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
        );
}

fn magpie_routes(cfg: &mut web::ServiceConfig) {
    cfg.route(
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
    );
}

fn config_section_routes(cfg: &mut web::ServiceConfig) {
    const PROVIDERS: &str = "/bamboo/config/sections/providers";
    const MCP: &str = "/bamboo/config/sections/mcp";
    const SECTION: &str = "/bamboo/config/sections/{section}";
    const CREDENTIAL: &str = "/bamboo/config/credentials/{credential_ref}";
    const CONNECT: &str = "/bamboo/config/connect";
    const MASKING: &str = "/bamboo/keyword-masking";
    cfg.route(PROVIDERS, get().to(settings::get_provider_section))
        .route(PROVIDERS, put().to(settings::put_provider_section))
        .route(MCP, get().to(settings::get_mcp_section))
        .route(MCP, put().to(settings::put_mcp_section))
        .route(SECTION, get().to(settings::get_typed_section))
        .route(SECTION, put().to(settings::put_typed_section))
        .route(SECTION, patch().to(settings::patch_typed_section))
        .route(
            "/bamboo/config/sections/{section}/reset",
            post().to(settings::reset_typed_section),
        )
        .route(
            "/bamboo/config/credentials",
            get().to(settings::list_credentials),
        )
        .route(CREDENTIAL, get().to(settings::get_credential_status))
        .route(CREDENTIAL, put().to(settings::replace_credential))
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
        .route(CONNECT, get().to(settings::get_connect_config))
        .route(CONNECT, put().to(settings::put_connect_config))
        .route("/bamboo/proxy-auth", post().to(settings::set_proxy_auth))
        .route(
            "/bamboo/proxy-auth/status",
            get().to(settings::get_proxy_auth_status),
        )
        .route(MASKING, get().to(settings::get_keyword_masking_config))
        .route(MASKING, post().to(settings::update_keyword_masking_config))
        .route(
            "/bamboo/keyword-masking/validate",
            post().to(settings::validate_keyword_entries),
        );
}

fn skill_routes(cfg: &mut web::ServiceConfig) {
    cfg.route(
        "/bamboo/skills/local-install-target",
        get().to(skill::get_local_install_target),
    )
    .configure(skill::config);
}

fn provider_routes(cfg: &mut web::ServiceConfig) {
    const INSTANCES: &str = "/bamboo/settings/provider-instances";
    const INSTANCE: &str = "/bamboo/settings/provider-instances/{instance_id}";
    cfg.route(
        "/bamboo/provider-catalog",
        get().to(settings::get_provider_catalog),
    )
    .route(
        "/bamboo/provider-catalog/fetch-models",
        post().to(settings::fetch_catalog_models),
    )
    .route(INSTANCES, get().to(settings::list_provider_instances))
    .route(
        INSTANCES,
        post().to(settings::create_provider_instance_route),
    )
    .route(
        "/bamboo/settings/provider-instances/operations/{operation_id}",
        get().to(settings::get_provider_create_operation),
    )
    .route(INSTANCE, put().to(settings::update_provider_instance))
    .route(INSTANCE, delete().to(settings::delete_provider_instance))
    .route(
        "/bamboo/settings/provider-instances/{instance_id}/probe",
        post().to(settings::probe_provider_model),
    )
    .route(
        "/bamboo/settings/provider-instances/default",
        post().to(settings::set_default_provider_instance),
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
        get().to(settings::pool_decision),
    )
    .route(NODES, get().to(settings::list_nodes))
    .route(NODES, post().to(settings::create_node))
    .route(NODE, get().to(settings::get_node))
    .route(NODE, put().to(settings::update_node))
    .route(NODE, delete().to(settings::delete_node))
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
    .route(CLUSTER, put().to(settings::update_cluster))
    .route(CLUSTER, delete().to(settings::delete_cluster));
}

fn permission_routes(cfg: &mut web::ServiceConfig) {
    const ASK_RULES: &str = "/bamboo/permission/ask-rules";
    const RULE: &str = "/bamboo/permission/rules/{rule_id}";
    cfg.route(ASK_RULES, get().to(settings::get_permission_ask_rules))
        .route(ASK_RULES, put().to(settings::update_permission_ask_rules))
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
        );

    for path in ["/bamboo/permission/policy", "/bamboo/permission/rules"] {
        cfg.route(path, get().to(settings::get_permission_policy));
    }
    cfg.route(
        "/bamboo/permission/rules",
        post().to(settings::create_permission_rule),
    )
    .route(RULE, put().to(settings::update_permission_rule))
    .route(RULE, delete().to(settings::delete_permission_rule))
    .route(
        "/bamboo/permission/diagnose",
        post().to(settings::diagnose_permission),
    );
}
