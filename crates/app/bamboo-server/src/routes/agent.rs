use actix_web::{
    dev::HttpServiceFactory,
    web::{self, delete, get, patch, post, put},
};

use crate::handlers::agent::{
    browser, chat, execute, guidance, health, history, ledger, mcp, messages, metrics,
    notifications, plugin, projects, prompt_presets, respond, schedules, sessions, stop,
    supervisor, task, tickets, traces, worktrees,
};
use crate::handlers::{agent, settings};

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

/// `/api/v1/plugins` — install / update / list / remove (Wave 2 § HTTP
/// agent, `PLUGIN_PLAN.md`). See `handlers::agent::plugin`'s module docs for
/// the full request/response contract and the auth-gate note (this scope is
/// registered inside `agent_routes`'s `/api/v1` scope below, so it inherits
/// the same `enforce_access_password_middleware` wrap as every other
/// mutating route here — no new auth was added).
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

/// `/api/v1/ledger` exposes record reads, updates, cancellation and the
/// time-bucketed agenda using the same store as the `ledger` agent tool.
/// Registered inside `agent_routes`'s `/api/v1` scope below, so it inherits
/// the same `enforce_access_password_middleware` wrap as every other route
/// here. DELETE is a cancel transition — ledger records are never
/// hard-deleted.
fn ledger_scope() -> impl HttpServiceFactory {
    web::scope("/ledger")
        .route("/todos", get().to(ledger::todos))
        .route("/records", get().to(ledger::list_records))
        .route("/records", post().to(ledger::upsert_record))
        .route("/records/{record_id}", patch().to(ledger::patch_record))
        .route("/records/{record_id}", delete().to(ledger::delete_record))
        .route("/agenda", get().to(ledger::agenda))
}

/// Configure agent API routes (core agent functionality)
///
/// Routes for chat, execute, events, stop, history, task, respond, delete, health, metrics, mcp.
///
/// Per-session actions (execute/events/stop/history/task/respond/child-approval)
/// are registered TWICE: once under the canonical nested
/// `/sessions/{session_id}/…` form, and once more under their original flat
/// `/…/{session_id}` form as a legacy alias to the identical handler — see the
/// "canonical nested form" / "legacy flat aliases" comment blocks below.
/// #251 (finding 4).
pub fn agent_routes(cfg: &mut web::ServiceConfig) {
    let mut scope = web::scope("/api/v1")
        .wrap(actix_web::middleware::from_fn(
            settings::enforce_access_password_middleware,
        ))
        .service(crate::handlers::minilm::resource())
        .route("/bootstrap", get().to(agent::bootstrap::handler))
        .route("/supervisor/default", post().to(supervisor::open_default))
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
        )
        .service(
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
                    post()
                        .to(crate::app_state::ticket_application::project_manager::native_run::run),
                )
                .route("/inspect", post().to(tickets::inspect))
                .route("/changes", post().to(tickets::changes))
                .route("/control-receipt", post().to(tickets::control_receipt))
                .route("/update", post().to(tickets::update))
                .route("/requests/respond", post().to(tickets::respond))
                .route("/dispatch", post().to(tickets::dispatch))
                .route("/bind-work-session", post().to(tickets::bind_work_session))
                .route("/dispatch/{key:.*}", get().to(tickets::dispatch_query))
                .route("/artifacts/{hash}", get().to(tickets::artifact)),
        )
        .route("/browser/sessions/{session_id}", put().to(browser::open))
        .route("/browser/sessions/{session_id}", get().to(browser::state))
        .route(
            "/browser/sessions/{session_id}",
            delete().to(browser::close),
        )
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
        )
        .route("/chat", post().to(chat::submit))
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
        )
        // Session index / management (V2)
        .route(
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
        .route("/sessions/{session_id}/guidance", get().to(guidance::list))
        .route("/sessions/{session_id}/guidance", post().to(guidance::send))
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
        )
        // First-class Project registry. Register the literal migration route
        // before `/{id}` so it cannot be captured as a Project id.
        .route(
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
        .route(
            "/projects/{project_id}/worktrees",
            get().to(worktrees::list),
        )
        .route(
            "/projects/{project_id}/worktrees",
            post().to(worktrees::create),
        )
        .route(
            "/projects/{project_id}/worktrees/merge-state",
            get().to(worktrees::merge_state),
        )
        .route("/projects", get().to(projects::list_projects))
        .route("/projects", post().to(projects::create_project))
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
        .route("/projects/{project_id}", get().to(projects::get_project))
        .route(
            "/projects/{project_id}/session-categories",
            get().to(projects::project_session_categories),
        )
        .service(projects::category_suggestion::resource())
        .route(
            "/projects/{project_id}",
            patch().to(projects::patch_project),
        )
        .route(
            "/projects/{project_id}/workspaces",
            post().to(projects::bind_workspace),
        )
        .route(
            "/projects/{project_id}/workspaces",
            delete().to(projects::unbind_workspace),
        )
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
        )
        .route("/sessions/cleanup", post().to(sessions::cleanup_sessions))
        .route("/sessions/{session_id}", get().to(sessions::get_session))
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
        .route(
            "/sessions/{session_id}",
            patch().to(sessions::patch_session),
        )
        .route(
            "/sessions/{session_id}/regenerate-title",
            post().to(sessions::regenerate_session_title),
        )
        .route(
            "/sessions/{session_id}/clear",
            post().to(sessions::clear_session),
        )
        .route(
            "/sessions/{session_id}/compact",
            post().to(sessions::compact_session),
        )
        .route(
            "/sessions/{session_id}/compact",
            get().to(sessions::get_session_compaction),
        )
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
        )
        .service(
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
        // Message management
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
        .route(
            "/sessions/{session_id}/messages/{message_id}",
            patch().to(messages::patch_message),
        )
        .route(
            "/sessions/{session_id}/messages/{message_id}",
            delete().to(messages::delete_message),
        )
        .route(
            "/sessions/{session_id}/attachments/{attachment_id}",
            get().to(sessions::get_attachment),
        )
        // Schedules (timed tasks)
        .route("/schedules", get().to(schedules::list_schedules))
        .route("/schedules", post().to(schedules::create_schedule))
        .route("/schedules/preview", post().to(schedules::preview_schedule))
        .route(
            "/schedules/{schedule_id}",
            patch().to(schedules::patch_schedule),
        )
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
        .route(
            "/schedules/{schedule_id}",
            delete().to(schedules::delete_schedule),
        )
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
        )
        // Read-only execution defaults used when composing a turn.
        .route("/execute/defaults", get().to(execute::defaults_handler))
        // ── Session sub-resources — canonical nested form (#251 finding 4) ──
        // Flat aliases remain for session observation and control. Submitting
        // new input and resuming a turn both use POST /chat.
        .route(
            "/sessions/{session_id}/execute/retry",
            get().to(execute::retry_waiting_handler),
        )
        .route(
            "/sessions/{session_id}/events",
            get().to(agent::events::handler),
        )
        .route(
            "/sessions/{session_id}/runs/{run_id}/output",
            get().to(agent::run_output::handler),
        )
        .route(
            "/sessions/{session_id}/runs/stop",
            post().to(stop::stop_run),
        )
        .route(
            "/sessions/{session_id}/stop",
            post().to(stop::handler_with_run),
        )
        .route(
            "/sessions/{session_id}/background-command-wait/cancel",
            post().to(stop::cancel_background_command_wait),
        )
        .route(
            "/sessions/{session_id}/runs/{run_id}/background-commands/{command_id}",
            get().to(agent::background_command::handler),
        )
        .route("/sessions/{session_id}/history", get().to(history::handler))
        .route(
            "/sessions/{session_id}/history/reasoning/{reference}",
            get().to(history::reasoning),
        )
        .route(
            "/sessions/{session_id}/orchestration",
            get().to(task::orchestration),
        )
        .route(
            "/sessions/{session_id}/orchestration/recheck",
            post().to(task::refresh_delivery),
        )
        .route("/sessions/{session_id}/task", get().to(task::get_task_list))
        .route(
            "/sessions/{session_id}/task/exists",
            get().to(task::has_task_list),
        )
        .route(
            "/sessions/{session_id}/respond",
            post().to(respond::submit_response),
        )
        .route(
            "/sessions/{session_id}/respond/pending",
            get().to(respond::get_pending_question),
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
        )
        // Phase 2: deliver a human approval decision to a child sub-agent's
        // blocked gated tool (surfaced via AgentEvent::ChildApprovalRequested).
        .route(
            "/sessions/{child_session_id}/child-approval",
            post().to(agent::child_approval::handler),
        )
        // ── Legacy flat aliases (#251 finding 4) — kept byte-identical to their
        // pre-refactor paths, wired to the SAME handlers as the nested routes
        // above, so no existing client breaks.
        .route(
            "/execute/{session_id}/retry",
            get().to(execute::retry_waiting_handler),
        )
        .route("/events/{session_id}", get().to(agent::events::handler))
        // Account-scoped change feed: one resumable SSE stream across all
        // sessions (multi-client sync, replaces session-index polling).
        .route("/stream", get().to(agent::stream::handler))
        .route("/stop/{session_id}", post().to(stop::handler_with_run))
        .route(
            "/child-approval/{child_session_id}",
            post().to(agent::child_approval::handler),
        )
        .route("/history/{session_id}", get().to(history::handler))
        .route("/task/{session_id}", get().to(task::get_task_list))
        .route("/task/{session_id}/exists", get().to(task::has_task_list))
        .route("/respond/{session_id}", post().to(respond::submit_response))
        .route(
            "/respond/{session_id}/pending",
            get().to(respond::get_pending_question),
        )
        // Notification preferences (backend-owned; replaces frontend localStorage)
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
        // Metrics routes (agent metrics)
        .route(
            "/agent/metrics/compression-threshold-sweep",
            get().to(metrics::compression_threshold_sweep),
        )
        .route(
            "/metrics/compression-threshold-sweep",
            get().to(metrics::compression_threshold_sweep),
        )
        .route("/metrics/summary", get().to(metrics::summary))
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
        // Forward metrics routes (API proxy metrics)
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
        )
        // MCP routes
        .service(mcp_scope());

    // Plugin routes (Wave 2 § HTTP agent, PLUGIN_PLAN.md): install/update/
    // list/remove over /api/v1/plugins. Appended after the existing service
    // registrations above (not folded into the same builder chain) per
    // PLUGIN_PLAN.md's append-only convention for this file, to minimize
    // cross-branch conflicts with the other Wave-2 branches touching this
    // same builder. Sits behind the SAME `enforce_access_password_middleware`
    // wrap as everything else in this scope — see `plugin_scope`'s doc
    // comment.
    scope = scope.service(plugin_scope());

    // Ledger routes (personal-assistant ledger, Phase 7): appended after the
    // existing registrations per this file's append-only convention. Same
    // access-password middleware as everything else in this scope — see
    // `ledger_scope`'s doc comment.
    scope = scope.service(ledger_scope());
    scope = scope.service(crate::discussions::http::local_scope());

    scope = scope.service(
        web::resource("/sessions/{session_id}/loop")
            .route(get().to(agent::paced_loop::status))
            .route(post().to(agent::paced_loop::mutate)),
    );

    // Dev-only endpoints are a greenfield wipe of ALL sessions (`dev_reset`) with
    // no auth. Register them ONLY when explicitly enabled, so a production/Docker
    // deployment (release build, no env) never exposes an unauthenticated
    // data-wipe POST. #11.
    if dev_endpoints_enabled() {
        scope = scope.route("/dev/reset", post().to(agent::dev::reset));
    }

    // Bamboo internal routes (commands/settings/skills/tools/workspace/
    // provider-catalog/provider-instances/cluster-fabric) — nested
    // into this SAME `/api/v1` scope (not a second competing
    // `Scope("/api/v1")`) so they become reachable at the canonical prefix
    // while a separate `/v1` scope (`routes::bamboo_v1::bamboo_v1_routes`)
    // keeps mounting the identical routes as a legacy alias. #251 (finding 1)
    // — see `bamboo_v1::bamboo_relative_routes`'s doc comment for why this
    // must be a nested `.service()` call rather than its own top-level scope.
    // MUST be registered LAST in this scope: its own path prefix is empty
    // (`""`), which matches as a prefix of every remaining path — actix hands
    // a matched scope the whole request and does not fall through to
    // resources registered after it, so anything registered later here would
    // be silently shadowed (caught by
    // `dev_reset_route_registered_when_dev_endpoints_enabled` during
    // development, when `/dev/reset` 404'd after being registered before
    // this line).
    scope = scope.service(super::bamboo_v1::bamboo_relative_routes());

    cfg.service(scope);

    // Unversioned liveness/readiness probes (#251 finding 6). Registered at the
    // root — OUTSIDE the `/api/v1` scope and its access-password middleware — so
    // load balancers / Kubernetes can probe a stable, unauthenticated path. Both
    // are on the public allow-list in `is_public_access_route`; registering them
    // before the SPA static fallback means the fallback never shadows them.
    cfg.route("/healthz", get().to(health::healthz));
    cfg.route("/readyz", get().to(health::readyz));

    // v2-P1 (#181): the unified WebSocket multiplex. A single `GET /v2/stream`
    // WS replaces the two v1 SSE streams plus a `stop` control uplink. Behind
    // the SAME access-password middleware as `/api/v1`, so `local_bypass` keeps
    // desktop loopback frictionless and public access still requires the
    // password. The v1 SSE/REST endpoints above stay unchanged (dual-track).
    // v2-P2 (#181): `/v2/pair` is on the public whitelist (a new device has no
    // credential yet) and self-gates via the owner root password in its body.
    // `/v2/stream` stays GATED by the same middleware.
    // v2-P2 (#181, slice 2): `/v2/pair/code` (request a one-time code) and the
    // `/v2/devices` management endpoints (list / revoke / rotate) are all GATED
    // by the same middleware — only `/v2/pair` itself is on the public whitelist,
    // because a brand-new device redeeming a code has no credential yet.
    let v2_scope = web::scope("/v2")
        .wrap(actix_web::middleware::from_fn(
            settings::enforce_access_password_middleware,
        ))
        .route("/pair", post().to(settings::pair_device))
        .route("/pair/code", post().to(settings::create_pairing_code))
        .route("/devices", get().to(settings::list_devices))
        .route("/devices/{device_id}", delete().to(settings::revoke_device))
        .route(
            "/devices/{device_id}/rotate",
            post().to(settings::rotate_device),
        )
        .route("/stream", get().to(agent::ws_v2::handler));
    cfg.service(v2_scope);

    // (The `/v1/agents` HTTP control-plane registry was retired in Phase 3 — the
    // mailbox bus's connection table is the live-actor registry now; schedulable
    // selection queries it via `ListConnected`.)
}

/// Whether the dev-only HTTP endpoints (e.g. `POST /api/v1/dev/reset`) should be
/// registered. OFF by default in release builds; ON in debug builds (the local
/// dev workflow) or when `BAMBOO_ENABLE_DEV_ENDPOINTS` is explicitly truthy. #11.
fn dev_endpoints_enabled() -> bool {
    cfg!(debug_assertions) || dev_endpoints_env_enabled()
}

/// The env-var half of [`dev_endpoints_enabled`], split out so it's testable
/// independently of the build profile (`cfg!(debug_assertions)` is always true
/// under `cargo test`).
fn dev_endpoints_env_enabled() -> bool {
    std::env::var("BAMBOO_ENABLE_DEV_ENDPOINTS")
        .map(|v| {
            matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(false)
}

#[cfg(test)]
mod dev_gate_tests {
    use super::dev_endpoints_env_enabled;

    const VAR: &str = "BAMBOO_ENABLE_DEV_ENDPOINTS";

    // Single test so the process-global env var is mutated serially (no other test
    // reads this var). Saves/restores any pre-existing value.
    #[test]
    fn dev_endpoints_env_gate_is_off_by_default_and_only_on_for_truthy_values() {
        let saved = std::env::var(VAR).ok();

        std::env::remove_var(VAR);
        assert!(
            !dev_endpoints_env_enabled(),
            "unset -> dev endpoints OFF (production default)"
        );

        for off in ["0", "false", "no", "off", "", "  ", "maybe"] {
            std::env::set_var(VAR, off);
            assert!(
                !dev_endpoints_env_enabled(),
                "{off:?} must NOT enable dev endpoints"
            );
        }

        for on in [
            "1", "true", "TRUE", "True", "yes", "Yes", "on", "ON", " on ",
        ] {
            std::env::set_var(VAR, on);
            assert!(
                dev_endpoints_env_enabled(),
                "{on:?} must enable dev endpoints"
            );
        }

        match saved {
            Some(v) => std::env::set_var(VAR, v),
            None => std::env::remove_var(VAR),
        }
    }
}
