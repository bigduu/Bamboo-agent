//! Command-independent startup must finish before dispatch. Only the
//! foreground server owns rotating logs. Protocol output stays on stdout.
use super::*;

pub(super) fn configure(cli: &Cli, telemetry: &mut TelemetryGuard) -> bool {
    if cli.headless_json && cli.command.is_some() {
        exit_cli_startup_error(telemetry, true, "--json requires a headless -p run", 2);
    }
    let headless_json_output = cli.command.is_none()
        && cli.prompt.is_some()
        && (cli.stream_json || cli.headless_json)
        && !cli.echo;

    // `--config <path>` seeds `BAMBOO_DATA_DIR` (only when unset) with the data
    // directory it resolves to, so every flow that falls back to
    // `bamboo_config::paths::resolve_bamboo_dir()` (i.e. did not receive its own
    // explicit `--data-dir` / `ConnArgs::data_dir`) picks it up — that covers
    // `-p`, `serve`, `init`, `doctor`, `config`, `actor`, `mcp list`/`skills list`,
    // and every admin verb's `ConnArgs`. A subcommand's own explicit `--data-dir`
    // still wins (it's passed directly, not through the env fallback), and an
    // already-set `BAMBOO_DATA_DIR` wins over `--config` too — same
    // "explicit env wins" precedent as `--log-level`/`RUST_LOG` below.
    if let Some(path) = cli.config.as_deref() {
        match resolve_config_data_dir(path) {
            Ok(dir) => {
                if std::env::var_os("BAMBOO_DATA_DIR").is_none() {
                    // SAFETY: main thread, before any async runtime work reads the env.
                    unsafe {
                        std::env::set_var("BAMBOO_DATA_DIR", dir.as_os_str());
                    }
                }
            }
            Err(e) => {
                exit_cli_startup_error(
                    telemetry,
                    headless_json_output,
                    &format!("invalid --config '{}': {e}", path.display()),
                    2,
                );
            }
        }
    }

    // `--log-level` (or `-v`/`-vv` when `--log-level` is absent) seeds `RUST_LOG`
    // (only when unset) so every logging path — the fmt subscribers below AND
    // `serve`'s file logging — honors it uniformly. An explicit `RUST_LOG` still
    // wins. Validated to a plain level here (use `RUST_LOG` directly for
    // target-scoped directives).
    let requested_log_level = requested_log_level(cli.log_level.as_deref(), cli.verbose);
    if let Some(level) = requested_log_level {
        const LEVELS: [&str; 5] = ["error", "warn", "info", "debug", "trace"];
        if !LEVELS.contains(&level.to_ascii_lowercase().as_str()) {
            exit_cli_startup_error(
                telemetry,
                headless_json_output,
                &format!(
                    "invalid --log-level '{level}' (expected: {})",
                    LEVELS.join(" | ")
                ),
                2,
            );
        }
    }
    if let Some(level) =
        log_level_to_seed(std::env::var_os("RUST_LOG").is_some(), requested_log_level)
    {
        // SAFETY: consistent with the other env seeding in this file. We run
        // before any logging subscriber is installed and while the tokio
        // worker threads (already spawned by the runtime builder) are parked and
        // read no env, so this write races nothing in practice.
        unsafe {
            std::env::set_var("RUST_LOG", level);
        }
    }

    init_logging(cli);
    headless_json_output
}

fn init_logging(cli: &Cli) {
    // Initialize logging (file + stdout, with rotation). The standalone server
    // owns its quiet-by-default policy; embedding applications do not need to
    // pass a log-level argument based on how the binary was built.
    match &cli.command {
        Some(Commands::Serve(ServeArgs {
            background: true, ..
        })) => {}
        Some(Commands::Serve(ServeArgs {
            data_dir,
            supervisor_scope_native_confirmation,
            ..
        })) => {
            let home = data_dir
                .clone()
                .unwrap_or_else(bamboo_config::paths::resolve_bamboo_dir);
            if *supervisor_scope_native_confirmation {
                bamboo_agent::server::logging::init_server_logging_with_home_to_stderr(&home);
            } else {
                bamboo_agent::server::logging::init_server_logging_with_home(&home);
            }
        }
        Some(Commands::Config { .. }) => {
            // No file logging for config subcommand; stdout only.
            tracing_subscriber::fmt()
                .with_target(true)
                .with_env_filter(
                    tracing_subscriber::EnvFilter::try_from_default_env()
                        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
                )
                .init();
        }
        Some(Commands::Tui { .. }) => {
            // No logging subscriber: the TUI owns the terminal (raw mode +
            // alternate screen), so a stdout/stderr fmt layer would garble the
            // display. Matches the standalone `bamboo-tui` binary, which
            // installs none.
        }

        // All remaining variants use the same protocol-safe diagnostics writer.
        _ => {
            // Worker/CLI logs go to stderr only: stdin/stdout are part of the
            // bootstrap & streaming protocol and must stay clean. (`None` is
            // the top-level `-p` quick run, or bare `bamboo` -> help.)
            let sink = diagnostics::writer(cli.command.is_none());
            tracing_subscriber::fmt()
                .with_writer(move || sink.clone())
                .with_target(true)
                .with_env_filter(
                    tracing_subscriber::EnvFilter::try_from_default_env()
                        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
                )
                .init();
        }
    }
}

// A command-specific --data-dir takes precedence over the startup fallback.
// Call at the original startup point, before handing work to the command.
pub(super) fn bind_data_dir(home: &std::path::Path) {
    bamboo_config::paths::init_bamboo_dir(home.to_path_buf());
    bind_data_env(home);
}

pub(super) fn bind_data_env(home: &std::path::Path) {
    // SAFETY: the binary serializes its startup environment overrides before
    // dispatching the chosen server, ACP or headless action.
    unsafe {
        std::env::set_var("BAMBOO_DATA_DIR", home.as_os_str());
    }
}

pub(super) async fn quick(cli: Cli, headless_json_output: bool, telemetry: &mut TelemetryGuard) {
    let Some(prompt) = cli.prompt else {
        use clap::CommandFactory;
        let _ = Cli::command().print_help();
        exit_after_telemetry(telemetry, 2);
    };

    // `bamboo -p -` reads the prompt from stdin (pipe-friendly).
    let prompt = if prompt == "-" {
        use std::io::Read as _;
        let mut buf = String::new();
        if std::io::stdin().read_to_string(&mut buf).is_err() {
            exit_cli_startup_error(
                telemetry,
                headless_json_output,
                "failed to read prompt from stdin",
                1,
            );
        }
        let trimmed = buf.trim().to_string();
        if trimmed.is_empty() {
            exit_cli_startup_error(telemetry, headless_json_output, "empty prompt on stdin", 1);
        }
        trimmed
    } else if prompt.trim().is_empty() {
        exit_cli_startup_error(
            telemetry,
            headless_json_output,
            "empty prompt: provide text with -p or use -p - to read stdin",
            1,
        );
    } else {
        prompt
    };

    // --echo stays a bare actor-chain smoke (no server, no key).
    if cli.echo {
        let args = bamboo_agent::actor_cli::ActorRunArgs {
            prompt,
            model: cli.model,
            role: "cli".to_string(),
            workspace: cli.workspace,
            data_dir: cli.data_dir,
            echo: true,
            raw: cli.stream_json,
        };
        if let Err(e) = bamboo_agent::actor_cli::run(args).await {
            eprintln!("run failed: {e}");
            exit_after_telemetry(telemetry, 1);
        }
        return;
    }

    if headless_json_output && !std::io::IsTerminal::is_terminal(&std::io::stdout()) {
        bamboo_agent::server::notify_sinks::set_piped_json_output();
    }

    // Full headless server: same data-dir conventions as `serve`.
    let bamboo_home_dir = cli
        .data_dir
        .clone()
        .unwrap_or_else(bamboo_config::paths::resolve_bamboo_dir);

    bind_data_dir(&bamboo_home_dir);
    let args = bamboo_agent::headless::HeadlessArgs {
        prompt,
        session: cli.session,
        model: cli.model,
        workspace: cli.workspace,
        project_id: cli.project_id,
        data_dir: bamboo_home_dir,
        stream_json: cli.stream_json,
        permission_mode: cli.permission_mode,
        reasoning_effort: cli.reasoning_effort,
        skill_mode: cli.skill_mode,
        provider: cli.provider,
        timeout_secs: cli.timeout,
        protect_workspace_originals: cli.protect_workspace_originals,
        artifacts_dir: cli.artifacts_dir,
        recovery_dir: cli.recovery_dir,
        recovery_roots: cli.recovery_root,
    };
    let result = if let Some(id) = cli.request_id {
        bamboo_agent::headless::run_with_request_id(args, &id, cli.headless_json).await
    } else if cli.headless_json {
        bamboo_agent::headless::run_json(args).await
    } else {
        bamboo_agent::headless::run(args).await
    };
    if let Err(e) = result {
        eprintln!("run failed: {e}");
        exit_after_telemetry(telemetry, 1);
    }
}
