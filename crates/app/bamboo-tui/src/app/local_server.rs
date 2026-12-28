//! Offer and start a local server after the initial connection check.
use super::*;

/// Startup-only "start a local server?" y/n prompt (`AutoServeMode::Prompt`).
/// Exists ONLY before `App::run`'s main loop starts driving any other
/// modal — nothing after startup ever sets it again — which is why it is
/// checked first in `handle_key`'s modal-precedence chain.
pub struct ServeOffer {
    pub url: String,
}

/// The `serve` subcommand's own compiled-in defaults (`bamboo-config`'s
/// `default_port`/`default_bind`). Duplicated here rather than imported —
/// `bamboo-tui` intentionally has no dependency on the server crates (see
/// `Cargo.toml`) — and used only to decide whether the auto-spawned server
/// needs explicit `--port`/`--bind` overrides at all.
const DEFAULT_SERVER_PORT: u16 = 9562;
const DEFAULT_SERVER_BIND: &str = "127.0.0.1";

/// Split an http(s) URL's authority into `(host, port)`. Pure string
/// parsing — no new deps, no DNS resolution. Handles a bracketed IPv6 host
/// (`[::1]:9562`), userinfo (`user:pass@host`), and a missing port (`None`,
/// meaning the server's own default applies).
fn parse_authority(url: &str) -> (String, Option<u16>) {
    let without_scheme = url.split_once("://").map(|(_, rest)| rest).unwrap_or(url);
    // Drop any path/query/fragment after the authority.
    let authority = without_scheme
        .split(['/', '?', '#'])
        .next()
        .unwrap_or(without_scheme);
    // Drop userinfo, if present.
    let authority = authority
        .rsplit_once('@')
        .map(|(_, host)| host)
        .unwrap_or(authority);

    if let Some(rest) = authority.strip_prefix('[') {
        // Bracketed IPv6: `[::1]:9562` or bare `[::1]`.
        let mut parts = rest.splitn(2, ']');
        let host = parts.next().unwrap_or(rest).to_string();
        let port = parts
            .next()
            .and_then(|tail| tail.strip_prefix(':'))
            .and_then(|p| p.parse().ok());
        (host, port)
    } else {
        match authority.rsplit_once(':') {
            Some((host, port)) => (host.to_string(), port.parse().ok()),
            None => (authority.to_string(), None),
        }
    }
}

/// Whether `url`'s host is loopback (`127.0.0.1`/`127.x.x.x`, `localhost`,
/// `::1` — bracketed or not) — i.e. safe to offer auto-starting a local
/// `bamboo serve` for. A hostname other than the literal `localhost` is
/// never resolved/DNS-checked; this is a syntactic check only, matching
/// `parse_authority`'s no-new-deps string parsing. The `127.x.x.x` case
/// parses `host` as a strict `Ipv4Addr` literal (std, no new dep) rather
/// than `starts_with("127.")` — the latter would also match a non-loopback
/// hostname like `127.0.0.1.evil.example.com`, wrongly offering/auto-
/// starting a local server for what the operator meant as a remote URL.
pub fn is_loopback_url(url: &str) -> bool {
    let (host, _) = parse_authority(url);
    host == "localhost"
        || host == "::1"
        || host
            .parse::<std::net::Ipv4Addr>()
            .is_ok_and(|ip| ip.octets()[0] == 127)
}

/// `bamboo`'s platform binary name, used both by `discover_bamboo_bin` and
/// its tests.
pub(super) fn bamboo_bin_name() -> &'static str {
    if cfg!(windows) {
        "bamboo.exe"
    } else {
        "bamboo"
    }
}

/// Resolve the `bamboo` binary to spawn for auto-serve, in precedence order:
/// (a) `$BAMBOO_BIN`, if set — even when the path doesn't exist, so a
///     typo'd override fails loudly at spawn time instead of silently
///     falling through to a different binary; (b) a `bamboo`/`bamboo.exe`
///     binary sitting next to the running `bamboo-tui` executable (the
///     layout when both ship together, e.g. bodhi's sidecar bundle); (c) the
///     first `bamboo` found on `$PATH`.
///
/// Takes its inputs as plain parameters instead of reading
/// `std::env`/`std::env::current_exe` itself — the caller
/// (`App::spawn_local_server`) snapshots the environment once, which keeps
/// this function pure and its tests parallel-safe (no process-global env
/// mutation to serialize against).
pub fn discover_bamboo_bin(
    env_override: Option<PathBuf>,
    exe_dir: Option<&Path>,
    path_var: Option<&str>,
) -> Option<PathBuf> {
    if let Some(path) = env_override {
        return Some(path);
    }
    let name = bamboo_bin_name();
    if let Some(dir) = exe_dir {
        let candidate = dir.join(name);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    if let Some(path_var) = path_var {
        for dir in std::env::split_paths(path_var) {
            let candidate = dir.join(name);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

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
