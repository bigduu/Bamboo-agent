//! Offer and start a local server after the initial connection check.
use super::*;

impl App {
    /// Drive the startup "start a local server?" offer (`ServeOffer`):
    /// `y`/Enter starts the spawn flow (`spawn_local_server`); `n`/Esc
    /// dismisses without spawning, leaving the operator to restart with
    /// `--auto-serve` or start `bamboo serve` themselves. Every other key is
    /// swallowed — see the modal-precedence doc on `handle_key`.
    pub(super) fn handle_serve_offer_key(&mut self, key: KeyEvent) {
        let Some(action) = self.resolve_context_action(ActionContext::ServeOffer, key) else {
            return;
        };
        match action {
            ActionId::Confirm => {
                self.serve_offer = None;
                self.spawn_local_server();
            }
            ActionId::Reject => {
                self.serve_offer = None;
                self.status_message =
                    "Not connected — restart with --auto-serve or start 'bamboo serve' yourself"
                        .to_string();
            }
            _ => {}
        }
    }

    /// Resolve the `bamboo` binary and spawn `bamboo serve` as an auto-serve
    /// child. Everything here is off the UI loop except the actual
    /// `Command::spawn()` call, which is synchronous but non-blocking (it
    /// forks/execs and returns immediately, it doesn't wait on the child) —
    /// only the health-poll wait *after* the spawn is a `tokio::spawn`'d
    /// task. The `Child` is created and stored here (not inside that task)
    /// so it lands in `self.spawned_server` — and hence gets `kill_on_drop`
    /// protection — before this function returns, rather than floating in a
    /// detached task with no owner in the meantime.
    pub(super) fn spawn_local_server(&mut self) {
        let Some(bin) = discover_bamboo_bin(
            std::env::var_os("BAMBOO_BIN").map(PathBuf::from),
            std::env::current_exe()
                .ok()
                .as_deref()
                .and_then(Path::parent),
            std::env::var("PATH").ok().as_deref(),
        ) else {
            self.notify(
                NoticeLevel::Error,
                "Can't find a `bamboo` binary to auto-start — set BAMBOO_BIN or add it to PATH",
            );
            return;
        };

        // `serve`'s stdout is NOT quiet (tracing_subscriber fmt lines plus a
        // raw `println!`) — inheriting it here would corrupt this
        // alternate-screen TUI, so both streams are redirected to a log file
        // instead (mirrors bodhi's sidecar, which drains and re-logs rather
        // than inheriting).
        let log_path = std::env::temp_dir().join("bamboo-tui-server.log");
        let (stdout_file, stderr_file) = match std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .and_then(|f| Ok((f.try_clone()?, f)))
        {
            Ok(files) => files,
            Err(e) => {
                self.notify(
                    NoticeLevel::Error,
                    format!("Failed to open server log {}: {e}", log_path.display()),
                );
                return;
            }
        };

        let mut args = vec![
            "serve".to_string(),
            // Crash-safe orphan guard: `serve` exits if this TUI process
            // disappears without running any cleanup (SIGKILL) — the second
            // line of defense behind `spawned_server`'s `kill_on_drop`.
            "--parent-pid".to_string(),
            std::process::id().to_string(),
        ];
        let (host, port) = parse_authority(&self.client.base_url);
        if let Some(port) = port {
            if port != DEFAULT_SERVER_PORT {
                args.push("--port".to_string());
                args.push(port.to_string());
                args.push("--bind".to_string());
                args.push(if host.is_empty() {
                    DEFAULT_SERVER_BIND.to_string()
                } else {
                    host
                });
            }
        }

        let mut command = Command::new(&bin);
        command
            .args(&args)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::from(stdout_file))
            .stderr(std::process::Stdio::from(stderr_file))
            .kill_on_drop(true);

        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(e) => {
                self.notify(
                    NoticeLevel::Error,
                    format!(
                        "Failed to spawn {} serve: {e} (log: {})",
                        bin.display(),
                        log_path.display()
                    ),
                );
                return;
            }
        };
        // `Child::id()` only returns `None` once the child has already been
        // reaped (`wait`ed on) — never true immediately after a successful
        // `spawn()`, so `0` here is unreachable in practice, not a silently
        // wrong pid.
        let pid = child.id().unwrap_or(0);

        let Some(tx) = self.event_tx.clone() else {
            // No event loop to report back to (shouldn't happen — `run` sets
            // this before the health check that leads here) — best-effort
            // kill so an orphaned child isn't left behind either.
            let _ = child.start_kill();
            return;
        };
        self.spawned_server = Some(child);
        self.status_message = "Starting local server...".to_string();

        let client = self.client.clone();
        tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
            loop {
                if matches!(client.health().await, Ok(true)) {
                    let _ = tx.send(AppEvent::LocalServerReady(Ok(pid)));
                    return;
                }
                if tokio::time::Instant::now() >= deadline {
                    let _ = tx.send(AppEvent::LocalServerReady(Err(format!(
                        "local server did not become healthy within 20s (log: {})",
                        log_path.display()
                    ))));
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            }
        });
    }
}
