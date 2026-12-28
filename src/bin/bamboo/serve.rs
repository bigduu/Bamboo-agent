//! Process setup for the server, including foreground and managed startup.
use super::*;

pub(super) async fn run(args: ServeArgs, telemetry: &mut TelemetryGuard) {
    let bamboo_home_dir = args
        .data_dir
        .clone()
        .unwrap_or_else(bamboo_config::paths::resolve_bamboo_dir);
    if args.background {
        if let Err(error) = background_serve::launch(&bamboo_home_dir, args).await {
            eprintln!("Failed to start Bamboo in the background: {error}");
            exit_after_telemetry(telemetry, 1);
        }
        return;
    }
    let ServeArgs {
        port,
        bind,
        static_dir,
        workers,
        require_password,
        password,
        password_file,
        parent_pid,
        supervisor_scope_native_confirmation,
        background_ready_file,
        ..
    } = args;
    let is_background_child = background_ready_file.is_some();
    let password = if is_background_child {
        match background_serve::read_password() {
            Ok(password) => password,
            Err(error) => {
                eprintln!("Cannot read Bamboo background startup parameters: {error}");
                exit_after_telemetry(telemetry, 1);
            }
        }
    } else {
        password
    };

    startup::bind_data_dir(&bamboo_home_dir);
    // Load config (with env var overrides already applied)
    // If --data-dir is specified, load from that directory.
    let mut config = bamboo_llm::Config::from_data_dir(Some(bamboo_home_dir.clone()));

    // Apply CLI argument overrides (highest priority)
    if let Some(p) = port {
        config.server.port = p;
    }
    if let Some(b) = bind {
        config.server.bind = b;
    }
    if let Some(s) = static_dir {
        config.server.static_dir = Some(s);
    }
    if let Some(w) = workers {
        config.server.workers = w;
    }

    // Map config-level worker count into an env var that the server entrypoints can
    // consume without requiring breaking signature changes.
    // SAFETY: Still on the main thread before async work begins.
    if workers.is_some() || std::env::var("BAMBOO_WORKERS").is_err() {
        unsafe {
            std::env::set_var("BAMBOO_WORKERS", config.server.workers.to_string());
        }
    }

    // Orphan guard: when spawned as a sidecar, watch the parent process and
    // exit if it goes away — normal exit OR SIGKILL/force-quit, which run no
    // cleanup. Polled on a dedicated OS thread so it is independent of the
    // async runtime (once actix-web is serving it owns the runtime) and of
    // how the parent wired our stdio — a Tauri sidecar does not hand us a
    // pipe whose EOF we could watch, so a PID poll is the portable signal.
    if let Some(ppid) = parent_pid {
        bamboo_agent::process_owner::spawn_orphan_guard(ppid, "bamboo-sidecar", None, None);
    }
    // Desktop notification sink default posture (see
    // `notify_sinks::desktop::desktop_enabled`): a sidecar runs under a
    // native shell (e.g. Bodhi) that owns notification UX, so the
    // desktop sink's "auto" default flips off in that mode. Set once,
    // here, before the Actix runtime starts.
    bamboo_agent::server::notify_sinks::set_sidecar_mode(parent_pid.is_some());

    // Start server using the unified config
    if supervisor_scope_native_confirmation {
        eprintln!("Starting Bamboo server at {}", config.server_addr());
    } else {
        println!("Starting Bamboo server at {}", config.server_addr());
    }
    // v2-P1 (#181): honor `server.tls` for in-process TLS termination
    // (fail-fast on bad/missing certs); absent → unchanged plaintext.
    let tls = config.server.tls.clone();
    let shutdown_directory = parent_pid.and_then(|_| {
        std::env::var_os(bamboo_agent::server::MANAGED_SHUTDOWN_DIR_ENV).map(PathBuf::from)
    });
    let result = if let Some(directory) = shutdown_directory {
        bamboo_agent::server::run_with_managed_shutdown(
            bamboo_home_dir,
            config.server.port,
            &config.server.bind,
            config.server.static_dir.clone(),
            tls,
            supervisor_scope_native_confirmation,
            directory,
        )
        .await
    } else if supervisor_scope_native_confirmation {
        bamboo_agent::server::run_with_native_scope_confirmation(
            bamboo_home_dir,
            config.server.port,
            &config.server.bind,
            config.server.static_dir.clone(),
            tls,
        )
        .await
    } else if parent_pid.is_none() {
        use bamboo_agent::server::StartupPassword;

        let startup_password = match password {
            Some(password) => StartupPassword::Set(password),
            None => StartupPassword::Initialize {
                required: require_password
                    || password_file.is_some()
                    || ((is_background_child || access_password::is_interactive())
                        && !bamboo_server::config::is_loopback_bind(&config.server.bind)),
                read_initial_password: Box::new(move || {
                    access_password::read_initial_password(password_file.as_deref())
                }),
            },
        };
        bamboo_agent::server::run_with_startup_access_password(
            bamboo_home_dir,
            config.server.port,
            &config.server.bind,
            config.server.static_dir.clone(),
            tls,
            startup_password,
            background_ready_file.map(background_serve::notify_listening),
        )
        .await
    } else {
        bamboo_agent::server::run_with_bind_and_static_tls(
            bamboo_home_dir,
            config.server.port,
            &config.server.bind,
            config.server.static_dir.clone(),
            tls,
        )
        .await
    };

    if let Err(e) = result {
        eprintln!("Failed to start server: {}", e);
        exit_after_telemetry(telemetry, 1);
    }
}
