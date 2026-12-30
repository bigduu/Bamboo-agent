use actix_web::{
    dev::HttpServiceFactory,
    web::{self, delete, get, patch, post, put},
};

use super::{bamboo_v1::shared_v1_routes, native_scope};
use crate::handlers::{
    agent::{
        self, browser, chat, guidance, health, ledger, mcp, messages, metrics, notifications,
        plugin, proactive, projects, prompt_presets, respond, schedules, sessions, stop,
        supervisor, task, tickets, traces, worktrees,
    },
    settings,
};

/// Register the canonical API, public health probes and device endpoints.
pub fn agent_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(native_scope("/api/v1", agent_v1_routes))
        .route("/healthz", get().to(health::healthz))
        .route("/readyz", get().to(health::readyz))
        .service(native_scope("/v2", device_routes));
}

fn agent_v1_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(crate::handlers::minilm::resource())
        .route("/bootstrap", get().to(agent::bootstrap::handler))
        .configure(supervisor_routes)
        .service(
            web::scope("/personal/followups")
                .app_data(web::JsonConfig::default().limit(32 * 1024))
                .route("", get().to(proactive::snapshot))
                .route("/status", get().to(proactive::status))
                .route("/actions", post().to(proactive::edit)),
        )
        .service(
            web::scope("/personal/project-reports")
                .app_data(web::JsonConfig::default().limit(32 * 1024))
                .route("", get().to(proactive::reports))
                .route("/status", get().to(proactive::reports_status))
                .route("/actions", post().to(proactive::edit_reports)),
        )
        .service(tickets_scope())
        .configure(browser_routes)
        .configure(chat_routes)
        .configure(session_index_routes)
        .configure(project_routes)
        .configure(session_management_routes)
        .configure(message_routes)
        .configure(schedule_routes)
        .configure(session_action_routes)
        .route("/stream", get().to(agent::stream::handler))
        .route(
            "/notifications/preferences",
            get().to(notifications::get_preferences),
        )
        .route(
            "/notifications/preferences",
            put().to(notifications::update_preferences),
        )
        .route(
            "/notifications/test",
            post().to(notifications::send_test_notification),
        )
        .route(
            "/sessions/{session_id}",
            delete().to(agent::delete::handler),
        )
        .route("/health", get().to(health::handler))
        .configure(metrics_routes)
        .service(mcp_scope())
        .service(plugin_scope())
        .service(ledger_scope())
        .service(crate::discussions::http::local_scope())
        .service(
            web::resource("/sessions/{session_id}/loop")
                .route(get().to(agent::paced_loop::status))
                .route(post().to(agent::paced_loop::mutate)),
        );

    if cfg!(debug_assertions)
        || dev_endpoints_requested(std::env::var("BAMBOO_ENABLE_DEV_ENDPOINTS").ok().as_deref())
    {
        cfg.route("/dev/reset", post().to(agent::dev::reset));
    }

    cfg.configure(shared_v1_routes);
}

fn mcp_scope() -> impl HttpServiceFactory {
    web::scope("/mcp")
        .route("/servers", get().to(mcp::list_servers))
        .route("/servers", post().to(mcp::add_server))
        .route("/servers/import", post().to(mcp::import_servers))
        .route("/servers/{id}", get().to(mcp::get_server))
        .route("/servers/{id}", put().to(mcp::update_server))
        .route("/servers/{id}", delete().to(mcp::delete_server))
        .route("/servers/{id}/connect", post().to(mcp::connect_server))
        .route(
            "/servers/{id}/disconnect",
            post().to(mcp::disconnect_server),
        )
        .route("/servers/{id}/refresh", post().to(mcp::refresh_tools))
        .route("/servers/{id}/tools", get().to(mcp::get_server_tools))
        .route("/tools", get().to(mcp::list_tools))
}

pub(crate) fn plugin_scope() -> impl HttpServiceFactory {
    web::scope("/plugins")
        .route("", get().to(plugin::list_plugins))
        .route("/install", post().to(plugin::install_plugin))
        .route("/publishers", get().to(plugin::publisher_policy))
        .route("/publishers", post().to(plugin::change_publisher_policy))
        .route("/models/minilm", get().to(plugin::local_model::status))
        .route(
            "/models/minilm/install",
            post().to(plugin::local_model::install),
        )
        .route("/official/{id}/release", get().to(plugin::official_release))
        .route("/jiandu/setup", get().to(plugin::jiandu_setup))
        .route("/jiandu/app/install", post().to(plugin::install_jiandu_app))
        .route("/jiandu/app/update", post().to(plugin::update_jiandu_app))
        .route(
            "/official/jiandu/trust",
            post().to(plugin::trust_official_jiandu),
        )
        .route("/nova/app", get().to(plugin::nova_app))
        .route("/nova/app/install", post().to(plugin::install_nova_app))
        .route("/nova/app/update", post().to(plugin::update_nova_app))
        .route("/nova/app/start", post().to(plugin::start_nova_app))
        .route(
            "/official/jiandu/install",
            post().to(plugin::install_official_jiandu),
        )
        .route("/{id}/hooks", get().to(plugin::plugin_hooks))
        .route("/{id}/hooks/review", post().to(plugin::review_plugin_hooks))
        .route("/{id}/update", post().to(plugin::update_plugin))
        .route("/{id}", delete().to(plugin::remove_plugin))
}

fn ledger_scope() -> impl HttpServiceFactory {
    web::scope("/ledger")
        .route("/todos", get().to(ledger::todos))
        .route("/records", get().to(ledger::list_records))
        .route("/records", post().to(ledger::upsert_record))
        .route("/records/{record_id}", patch().to(ledger::patch_record))
        .route("/records/{record_id}", delete().to(ledger::delete_record))
        .route("/agenda", get().to(ledger::agenda))
}

fn supervisor_routes(cfg: &mut web::ServiceConfig) {
    cfg.route("/supervisor/default", post().to(supervisor::open_default))
        .service(
            web::resource("/supervisor/default/scope")
                .route(get().to(supervisor::inspect_project_scope))
                .route(put().to(supervisor::configure_project_scope)),
        )
        .route(
            "/supervisor/default/sessions",
            get().to(supervisor::inspect_managed_sessions),
        )
        .route(
            "/supervisor/default/approvals",
            get().to(respond::list_supervisor_approval_cards),
        )
        .route(
            "/supervisor/default/approvals/receipt",
            get().to(supervisor::read_approval_receipt),
        )
        .route(
            "/supervisor/default/sessions/{target_id}/history",
            post().to(supervisor::inspect_managed_history),
        )
        .route(
            "/supervisor/default/sessions/{target_id}",
            put().to(supervisor::configure_managed_session),
        );
}

fn tickets_scope() -> impl HttpServiceFactory {
    web::scope("/tickets")
        .configure(tickets::codex_handoff::configure)
        .configure(tickets::patrol::configure)
        .configure(tickets::ready_policy::configure)
        .configure(tickets::sprints::configure)
        .configure(tickets::token_budget::configure)
        .route("/scope", get().to(tickets::scope))
        .route("/initialize", post().to(tickets::initialize))
        .route("/overview", get().to(tickets::overview))
        .route("/world", post().to(tickets::world))
        .route("/ingress/{message_id}", get().to(tickets::inspect_ingress))
        .route(
            "/ingress/{message_id}/dismiss",
            post().to(tickets::dismiss_ingress),
        )
        .route("/search", post().to(tickets::search))
        .route("/project-board", post().to(tickets::project_board))
        .route(
            "/project-run",
            post().to(crate::app_state::ticket_application::project_manager::native_run::run),
        )
        .route("/inspect", post().to(tickets::inspect))
        .route("/changes", post().to(tickets::changes))
        .route("/control-receipt", post().to(tickets::control_receipt))
        .route("/update", post().to(tickets::update))
        .route("/requests/respond", post().to(tickets::respond))
        .route("/dispatch", post().to(tickets::dispatch))
        .route("/bind-work-session", post().to(tickets::bind_work_session))
        .route("/dispatch/{key:.*}", get().to(tickets::dispatch_query))
        .route("/artifacts/{hash}", get().to(tickets::artifact))
}

fn browser_routes(cfg: &mut web::ServiceConfig) {
    const BROWSER_SESSION: &str = "/browser/sessions/{session_id}";
    cfg.route(BROWSER_SESSION, put().to(browser::open))
        .route(BROWSER_SESSION, get().to(browser::state))
        .route(BROWSER_SESSION, delete().to(browser::close))
        .route(
            "/browser/sessions/{session_id}/tabs",
            post().to(browser::tab_create),
        )
        .route(
            "/browser/sessions/{session_id}/tabs/activate",
            post().to(browser::tab_activate),
        )
        .route(
            "/browser/sessions/{session_id}/tabs/close",
            post().to(browser::tab_close),
        )
        .route(
            "/browser/sessions/{session_id}/navigate",
            post().to(browser::navigate),
        )
        .route(
            "/browser/sessions/{session_id}/history",
            post().to(browser::history),
        )
        .route(
            "/browser/sessions/{session_id}/viewport",
            post().to(browser::viewport),
        )
        .route(
            "/browser/sessions/{session_id}/input",
            post().to(browser::input),
        )
        .route(
            "/browser/sessions/{session_id}/dialog",
            post().to(browser::dialog_respond),
        )
        .route("/browser/sessions/{session_id}/dom", get().to(browser::dom))
        .route(
            "/browser/sessions/{session_id}/frame",
            get().to(browser::frame),
        )
        .route(
            "/browser/sessions/{session_id}/screenshot",
            get().to(browser::screenshot),
        );
}

fn chat_routes(cfg: &mut web::ServiceConfig) {
    cfg.route("/chat", post().to(chat::submit))
        .route("/chat/recover", post().to(chat::recover_first_chat))
        .service(agent::draft_completion::resource())
        .service(agent::side_chat::routes())
        .route(
            "/sessions/{session_id}/goal/resume",
            post().to(chat::resume_goal),
        )
        .route(
            "/prompt-presets",
            get().to(prompt_presets::list_prompt_presets),
        )
        .route(
            "/prompt-presets",
            post().to(prompt_presets::create_prompt_preset),
        )
        .route(
            "/prompt-presets/{preset_id}",
            patch().to(prompt_presets::patch_prompt_preset),
        )
        .route(
            "/prompt-presets/{preset_id}",
            delete().to(prompt_presets::delete_prompt_preset),
        );
}

fn session_index_routes(cfg: &mut web::ServiceConfig) {
    const GUIDANCE: &str = "/sessions/{session_id}/guidance";
    cfg.route(
        "/runs/active",
        get().to(sessions::running_sessions_snapshot),
    )
    .route(
        "/subagents/team/{session_id}",
        get().to(agent::subagent_snapshot::team),
    )
    .route(
        "/subagents/snapshot",
        get().to(agent::subagent_snapshot::handler),
    )
    .route(
        "/actors/{root_id}/snapshot",
        get().to(agent::actor_snapshot::handler),
    )
    .route(GUIDANCE, get().to(guidance::list))
    .route(GUIDANCE, post().to(guidance::send))
    .route(
        "/sessions/{session_id}/guidance/{message_id}",
        delete().to(guidance::cancel),
    )
    .route(
        "/sessions/{session_id}/dead-letters",
        get().to(agent::dead_letters::inspect),
    )
    .route(
        "/sessions/{session_id}/cache-diagnostics",
        get().to(traces::cache_diagnostics),
    )
    .route("/sessions/{session_id}/traces", get().to(traces::list))
    .route(
        "/sessions/{session_id}/traces/{trace_id}",
        get().to(traces::detail),
    )
    .route(
        "/sessions/{session_id}/dead-letters/{message_id}/retry",
        post().to(agent::dead_letters::retry),
    )
    .route("/sessions", get().to(sessions::list_sessions))
    .route("/sessions", post().to(sessions::create_session))
    .service(sessions::content_search::resource())
    .service(sessions::file_preview::resource())
    .route(
        "/session-create-operations/{key}",
        get().to(sessions::get_session_create_operation),
    );
}

fn project_routes(cfg: &mut web::ServiceConfig) {
    const WORKTREES: &str = "/projects/{project_id}/worktrees";
    const PROJECT: &str = "/projects/{project_id}";
    const WORKSPACES: &str = "/projects/{project_id}/workspaces";
    cfg.route(
        "/projects/migrations/legacy/dry-run",
        post().to(projects::legacy_dry_run),
    )
    .route(
        "/worktrees/preferences",
        get().to(worktrees::get_preferences),
    )
    .route(
        "/worktrees/preferences",
        put().to(worktrees::set_preferences),
    )
    .route(
        "/worktrees/validate-root",
        post().to(worktrees::validate_root),
    )
    .route(WORKTREES, get().to(worktrees::list))
    .route(WORKTREES, post().to(worktrees::create))
    .route(
        "/projects/{project_id}/worktrees/merge-state",
        get().to(worktrees::merge_state),
    )
    .route("/projects", get().to(projects::list_projects))
    .route("/projects", post().to(projects::create_project))
    .route("/projects/{project_id}/goals", get().to(proactive::goal))
    .service(
        web::resource("/projects/{project_id}/goals/actions")
            .app_data(web::JsonConfig::default().limit(32 * 1024))
            .route(post().to(proactive::edit_goal)),
    )
    .route(
        "/projects/{project_id}/manager",
        post().to(crate::app_state::ticket_application::project_manager::open),
    )
    .route(
        "/projects/{project_id}/scan",
        get().to(crate::app_state::ticket_application::project_scan::status),
    )
    .route(
        "/projects/{project_id}/scan",
        post().to(crate::app_state::ticket_application::project_scan::control),
    )
    .route(PROJECT, get().to(projects::get_project))
    .route(
        "/projects/{project_id}/session-categories",
        get().to(projects::project_session_categories),
    )
    .service(projects::category_suggestion::resource())
    .route(PROJECT, patch().to(projects::patch_project))
    .route(WORKSPACES, post().to(projects::bind_workspace))
    .route(WORKSPACES, delete().to(projects::unbind_workspace))
    .route(
        "/projects/{project_id}/resources",
        get().to(projects::project_resources),
    )
    .route(
        "/projects/{project_id}/archive",
        post().to(projects::archive_project),
    )
    .route(
        "/projects/{project_id}/unarchive",
        post().to(projects::unarchive_project),
    );
}

fn session_management_routes(cfg: &mut web::ServiceConfig) {
    const SESSION: &str = "/sessions/{session_id}";
    const COMPACT: &str = "/sessions/{session_id}/compact";
    cfg.route("/sessions/cleanup", post().to(sessions::cleanup_sessions))
        .route(SESSION, get().to(sessions::get_session))
        .route(
            "/sessions/{session_id}/root-mode-operations/{operation_id}",
            post().to(sessions::select_root_mode),
        )
        .service(
            web::resource("/sessions/{session_id}/version-migration")
                .route(get().to(sessions::inspect_session_version_migration))
                .route(post().to(sessions::migrate_session_version)),
        )
        .route(
            "/session-storage/archive-preview",
            get().to(sessions::preview_session_archives),
        )
        .route(
            "/sessions/{session_id}/storage-archive",
            post().to(sessions::archive_session),
        )
        .route(
            "/sessions/{session_id}/storage-archive/restore",
            post().to(sessions::restore_session_archive),
        )
        .route(
            "/sessions/{session_id}/named-agent-profiles",
            get().to(agent::named_agent_catalog::handler),
        )
        .route(
            "/sessions/{session_id}/root-mode-operations/{operation_id}/recover",
            post().to(sessions::recover_root_mode),
        )
        .route(
            "/sessions/{session_id}/copy",
            post().to(sessions::copy_session),
        )
        .route(
            "/sessions/{session_id}/fork",
            post().to(sessions::fork_session),
        )
        .route(
            "/sessions/{session_id}/system-prompt",
            get().to(sessions::get_system_prompt_snapshot),
        )
        .route(
            "/sessions/{session_id}/discoverable-tools",
            get().to(sessions::list_discoverable_tools),
        )
        .route(
            "/sessions/{session_id}/discoverable-tools",
            post().to(sessions::activate_discoverable_tools),
        )
        .route(
            "/sessions/{session_id}/discoverable-tools",
            delete().to(sessions::deactivate_discoverable_tools),
        )
        .route(SESSION, patch().to(sessions::patch_session))
        .route(
            "/sessions/{session_id}/regenerate-title",
            post().to(sessions::regenerate_session_title),
        )
        .route(
            "/sessions/{session_id}/clear",
            post().to(sessions::clear_session),
        )
        .route(COMPACT, post().to(sessions::compact_session))
        .route(COMPACT, get().to(sessions::get_session_compaction))
        .route(
            "/sessions/{session_id}/compact/history",
            get().to(sessions::get_compaction_history),
        )
        .route(
            "/sessions/{session_id}/compact/history",
            post().to(sessions::update_compaction_history),
        )
        .route(
            "/sessions/{session_id}/compact/review",
            post().to(sessions::start_summary_review),
        )
        .route(
            "/sessions/{session_id}/compact/review/{attempt}",
            get().to(sessions::summary_review_status),
        )
        .route(
            "/sessions/{session_id}/compact/review/{attempt}/cancel",
            post().to(sessions::cancel_summary_review),
        )
        .route(
            "/sessions/{session_id}/compact/{attempt_id}/recovery",
            post().to(sessions::respond_to_compaction),
        )
        .route(
            "/sessions/{session_id}/compact/{attempt_id}/cancel",
            post().to(sessions::cancel_session_compaction),
        )
        .route(
            "/sessions/{session_id}/project-dream/run",
            post().to(sessions::run_project_dream),
        );
}

fn message_routes(cfg: &mut web::ServiceConfig) {
    const MESSAGE: &str = "/sessions/{session_id}/messages/{message_id}";
    cfg.service(
        web::resource("/sessions/{session_id}/messages/{message_id}/corrections")
            .route(get().to(chat::corrections::list))
            .route(post().to(chat::corrections::apply)),
    )
    .service(
        web::resource("/sessions/{session_id}/correction-evidence")
            .route(get().to(chat::corrections::evidence::preview))
            .route(post().to(chat::corrections::evidence::apply)),
    )
    .service(
        web::resource("/sessions/{session_id}/correction-skill-draft")
            .route(get().to(chat::corrections::skill_draft::list))
            .route(post().to(chat::corrections::skill_draft::generate)),
    )
    .service(
        web::resource("/sessions/{session_id}/correction-recurrence")
            .route(post().to(chat::corrections::shadow::recurrence::compare)),
    )
    .service(
        web::resource("/sessions/{session_id}/correction-shadow")
            .route(get().to(chat::corrections::shadow::preview))
            .route(post().to(chat::corrections::shadow::propose)),
    )
    .route(
        "/sessions/{session_id}/messages/truncate",
        post().to(messages::truncate_messages),
    )
    .route(
        "/sessions/{session_id}/checkpoint/preview",
        post().to(messages::preview_checkpoint),
    )
    .route(
        "/sessions/{session_id}/checkpoint/confirm",
        post().to(messages::confirm_checkpoint),
    )
    .route(
        "/sessions/{session_id}/restore",
        post().to(messages::restore_session_state),
    )
    .route(MESSAGE, patch().to(messages::patch_message))
    .route(MESSAGE, delete().to(messages::delete_message))
    .route(
        "/sessions/{session_id}/attachments/{attachment_id}",
        get().to(sessions::get_attachment),
    );
}

fn schedule_routes(cfg: &mut web::ServiceConfig) {
    const SCHEDULE: &str = "/schedules/{schedule_id}";
    cfg.route("/schedules", get().to(schedules::list_schedules))
        .route("/schedules", post().to(schedules::create_schedule))
        .route("/schedules/preview", post().to(schedules::preview_schedule))
        .route(SCHEDULE, patch().to(schedules::patch_schedule))
        .route(
            "/schedules/{schedule_id}/name",
            patch().to(schedules::rename_schedule),
        )
        .route(
            "/schedules/{schedule_id}/interval",
            patch().to(schedules::set_schedule_interval),
        )
        .route(
            "/schedules/{schedule_id}/cron-expression",
            patch().to(schedules::set_schedule_cron_expression),
        )
        .route(
            "/schedules/{schedule_id}/once-at",
            patch().to(schedules::set_schedule_once_at),
        )
        .route(
            "/schedules/{schedule_id}/daily-time",
            patch().to(schedules::set_schedule_daily_time),
        )
        .route(
            "/schedules/{schedule_id}/weekly-time",
            patch().to(schedules::set_schedule_weekly_time),
        )
        .route(
            "/schedules/{schedule_id}/monthly-time",
            patch().to(schedules::set_schedule_monthly_time),
        )
        .route(
            "/schedules/{schedule_id}/prompt",
            patch().to(schedules::set_schedule_prompt),
        )
        .route(SCHEDULE, delete().to(schedules::delete_schedule))
        .route(
            "/schedules/{schedule_id}/run",
            post().to(schedules::run_now),
        )
        .route(
            "/schedules/{schedule_id}/sessions",
            get().to(schedules::list_sessions_for_schedule),
        )
        .route(
            "/schedules/{schedule_id}/runs",
            get().to(schedules::list_runs_for_schedule),
        )
        .route(
            "/schedules/{schedule_id}/runs/{run_id}/cancel",
            post().to(schedules::cancel_schedule_run),
        );
}

fn session_action_routes(cfg: &mut web::ServiceConfig) {
    cfg.route(
        "/execute/defaults",
        get().to(agent::execute::defaults_handler),
    );
    for path in [
        "/sessions/{session_id}/execute/retry",
        "/execute/{session_id}/retry",
    ] {
        cfg.route(path, get().to(agent::execute::retry_waiting_handler));
    }
    for path in ["/sessions/{session_id}/events", "/events/{session_id}"] {
        cfg.route(path, get().to(agent::events::handler));
    }
    for path in ["/sessions/{session_id}/stop", "/stop/{session_id}"] {
        cfg.route(path, post().to(stop::handler_with_run));
    }
    for path in ["/sessions/{session_id}/history", "/history/{session_id}"] {
        cfg.route(path, get().to(agent::history::handler));
    }
    for path in ["/sessions/{session_id}/task", "/task/{session_id}"] {
        cfg.route(path, get().to(task::get_task_list));
    }
    for path in [
        "/sessions/{session_id}/task/exists",
        "/task/{session_id}/exists",
    ] {
        cfg.route(path, get().to(task::has_task_list));
    }
    for path in ["/sessions/{session_id}/respond", "/respond/{session_id}"] {
        cfg.route(path, post().to(respond::submit_response));
    }
    for path in [
        "/sessions/{session_id}/respond/pending",
        "/respond/{session_id}/pending",
    ] {
        cfg.route(path, get().to(respond::get_pending_question));
    }
    for path in [
        "/sessions/{child_session_id}/child-approval",
        "/child-approval/{child_session_id}",
    ] {
        cfg.route(path, post().to(agent::child_approval::handler));
    }
    cfg.route(
        "/sessions/{session_id}/runs/{run_id}/output",
        get().to(agent::run_output::handler),
    )
    .route(
        "/sessions/{session_id}/runs/stop",
        post().to(stop::stop_run),
    )
    .route(
        "/sessions/{session_id}/background-command-wait/cancel",
        post().to(stop::cancel_background_command_wait),
    )
    .route(
        "/sessions/{session_id}/runs/{run_id}/background-commands/{command_id}",
        get().to(agent::background_command::handler),
    )
    .route(
        "/sessions/{session_id}/history/reasoning/{reference}",
        get().to(agent::history::reasoning),
    )
    .route(
        "/sessions/{session_id}/orchestration",
        get().to(task::orchestration),
    )
    .route(
        "/sessions/{session_id}/orchestration/recheck",
        post().to(task::refresh_delivery),
    )
    .route(
        "/sessions/{session_id}/task-requests",
        post().to(task::preview),
    )
    .route(
        "/sessions/{session_id}/task-requests/decision",
        post().to(task::decide),
    )
    .route(
        "/sessions/{session_id}/permission-decisions",
        post().to(respond::submit_permission_decision),
    );
}

fn metrics_routes(cfg: &mut web::ServiceConfig) {
    for path in [
        "/agent/metrics/compression-threshold-sweep",
        "/metrics/compression-threshold-sweep",
    ] {
        cfg.route(path, get().to(metrics::compression_threshold_sweep));
    }
    cfg.route("/metrics/summary", get().to(metrics::summary))
        .route("/metrics/by-model", get().to(metrics::by_model))
        .route("/metrics/sessions", get().to(metrics::sessions))
        .route(
            "/metrics/sessions/{session_id}",
            get().to(metrics::session_detail),
        )
        .route("/metrics/daily", get().to(metrics::daily))
        .route(
            "/metrics/usage-breakdown",
            get().to(metrics::usage_breakdown),
        )
        .route("/metrics/memory/summary", get().to(metrics::memory_summary))
        .route(
            "/metrics/memory/timeline",
            get().to(metrics::memory_timeline),
        )
        .route("/metrics/persistence", get().to(metrics::persistence))
        .route(
            "/metrics/forward/summary",
            get().to(metrics::forward_summary),
        )
        .route(
            "/metrics/forward/by-endpoint",
            get().to(metrics::forward_by_endpoint),
        )
        .route(
            "/metrics/forward/requests",
            get().to(metrics::forward_requests),
        )
        .route("/metrics/v2/summary", get().to(metrics::v2_unified_summary))
        .route(
            "/metrics/v2/timeline",
            get().to(metrics::v2_unified_timeline),
        );
}

fn device_routes(cfg: &mut web::ServiceConfig) {
    cfg.route("/pair", post().to(settings::pair_device))
        .route("/pair/code", post().to(settings::create_pairing_code))
        .route("/devices", get().to(settings::list_devices))
        .route("/devices/{device_id}", delete().to(settings::revoke_device))
        .route(
            "/devices/{device_id}/rotate",
            post().to(settings::rotate_device),
        )
        .route("/stream", get().to(agent::ws_v2::handler));
}

fn dev_endpoints_requested(value: Option<&str>) -> bool {
    value.is_some_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

#[test]
fn dev_endpoints_require_an_explicit_opt_in_outside_debug_builds() {
    assert!(!dev_endpoints_requested(None));
    for off in ["0", "false", "no", "off", "", "  ", "maybe"] {
        assert!(!dev_endpoints_requested(Some(off)), "{off:?}");
    }
    for on in [
        "1", "true", "TRUE", "True", "yes", "Yes", "on", "ON", " on ",
    ] {
        assert!(dev_endpoints_requested(Some(on)), "{on:?}");
    }
}
