//! Bamboo binary entry point
//!
//! Standalone HTTP server for Bamboo

use bamboo_llm::Config;
use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[path = "bamboo/access_password.rs"]
mod access_password;
#[path = "bamboo/background_serve.rs"]
mod background_serve;
#[path = "bamboo/diagnostics.rs"]
mod diagnostics;
#[path = "bamboo/nofile_limit.rs"]
mod nofile_limit;

#[derive(Parser)]
#[command(name = "bamboo")]
#[command(version)]
#[command(about = "A fully self-contained AI agent backend framework", long_about = None)]
#[command(
    after_help = "QUICK RUN (headless server):\n  bamboo -p \"your task\"               full agent run (incl. sub-agents), print result, exit\n  bamboo -p \"next step\" -s <session>  continue an existing session's loop\n  bamboo -p \"...\" -m provider:model   pin the model\n  bamboo -p \"ping\" --echo             no-key smoke of the actor chain (no server)\n  echo \"your task\" | bamboo -p -      read the prompt from stdin\n  bamboo completions zsh > ~/.zfunc/_bamboo   shell completions"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,

    /// Run a full headless agent on this prompt and print the result. Boots
    /// the complete server runtime (root tool surface incl. SubAgent, so it
    /// CAN spawn actor children), finishes when the whole tree finishes.
    #[arg(
        short = 'p',
        long = "prompt",
        global = false,
        allow_hyphen_values = true
    )]
    prompt: Option<String>,

    /// With -p: continue this existing session instead of creating a new one.
    #[arg(short = 's', long)]
    session: Option<String>,

    /// With -p: model as 'provider:model' OR a bare model id (bound to
    /// --provider, else the configured default provider). The model must be
    /// admitted for that provider. Defaults to the session/config selection.
    #[arg(short = 'm', long)]
    model: Option<String>,

    /// With -p: provider instance ID or protocol (anthropic, openai, gemini,
    /// or bodhi for configured gateways). Uses that provider's default
    /// model unless -m is given. For a one-shot custom endpoint, set the
    /// matching BAMBOO_<PROVIDER>_API_KEY, _BASE_URL and _MODEL variables.
    #[arg(long)]
    provider: Option<String>,

    /// With -p: working directory for a NEW session (defaults to the current dir).
    #[arg(long)]
    workspace: Option<PathBuf>,

    /// With -p: bind a NEW session to this first-class Project id. Continuing
    /// an existing session keeps its persisted Project membership.
    #[arg(long = "project-id")]
    project_id: Option<String>,

    /// With -p: data directory for settings and sessions (BAMBOO_DATA_DIR, then ~/.bamboo).
    #[arg(long)]
    data_dir: Option<PathBuf>,

    /// With -p: skip the server and run the bare actor chain with the echo
    /// executor (no LLM, no key) — transport smoke test only.
    #[arg(long)]
    echo: bool,

    /// With -p: NDJSON on stdout. Streams session and agent events, then a
    /// result with cumulative token usage. Startup errors also emit a result.
    /// Logs go to stderr.
    #[arg(long = "stream-json", alias = "raw")]
    stream_json: bool,

    /// Write one terminal result object as JSON to stdout for a full -p run.
    /// Logs go to stderr.
    #[arg(long = "json", requires = "prompt", conflicts_with_all = ["stream_json", "echo"])]
    headless_json: bool,

    /// With -p: back up visible input files from this exact workspace to the data directory before execution.
    #[arg(
        long,
        value_name = "ABSOLUTE_WORKSPACE",
        requires = "prompt",
        conflicts_with = "echo"
    )]
    protect_workspace_originals: Option<PathBuf>,

    /// Write a run report and ATIF trajectory to a directory reserved for this run.
    #[arg(long, value_name = "DIR", requires = "prompt", conflicts_with = "echo")]
    artifacts_dir: Option<PathBuf>,
    /// Private, existing directory for interrupted-run recovery. Keep outside observed roots.
    #[arg(
        long,
        value_name = "DIR",
        requires = "recovery_root",
        requires = "prompt",
        conflicts_with = "echo"
    )]
    recovery_dir: Option<PathBuf>,
    /// Dedicated output root for new-file recovery. Repeat to include private scratch space.
    #[arg(long, value_name = "DIR", requires = "recovery_dir")]
    recovery_root: Vec<PathBuf>,

    /// With -p: permission mode for the headless run, which has no interactive
    /// approver. One of: default | plan | accept-edits | dont-ask | bypass.
    /// Use `bypass` to let a tool-using agent run unattended (otherwise the run
    /// stalls at the first permission-gated tool such as exec_command).
    #[arg(long = "permission-mode")]
    permission_mode: Option<String>,

    /// With -p: reasoning effort override for this run. One of:
    /// none | low | medium | high | xhigh | max. Defaults to the active provider/config value.
    #[arg(long = "reasoning-effort")]
    reasoning_effort: Option<String>,

    /// With -p: per-run skill mode (e.g. `code`, `ask`); skill discovery then
    /// prefers `skills-<mode>` directories. Defaults to the session/config value.
    #[arg(long = "skill-mode")]
    skill_mode: Option<String>,

    /// With -p, cancel the whole run after this many seconds
    /// (wall clock; counts any permission-gate round trips). Cancels the same
    /// way Ctrl-C does, then exits non-zero. The runner sees the remaining time.
    /// Each HTTP attempt has a separate response headers deadline.
    ///
    /// By default, Bamboo waits up to 180s for response headers on each attempt
    /// (BAMBOO_LLM_RETRY_ATTEMPT_TIMEOUT_MS). A timeout can trigger a resend
    /// while the run still has time left. The total retry budget for one bounded
    /// request defaults to 600s (BAMBOO_LLM_RETRY_TOTAL_BUDGET_MS).
    /// Both variables take milliseconds. Explicit llm_retry settings take precedence.
    #[arg(long = "timeout", value_name = "SECONDS")]
    timeout: Option<u64>,

    /// Default log level when `RUST_LOG` is unset: error | warn | info | debug | trace.
    /// `RUST_LOG` still takes precedence when set. Takes priority over `-v`/`--verbose`.
    #[arg(long = "log-level", global = true)]
    log_level: Option<String>,

    /// Increase log verbosity when `--log-level`/`RUST_LOG` are unset: `-v` = debug,
    /// `-vv` (or more) = trace. Ignored if `--log-level` is given (more specific);
    /// `RUST_LOG` still wins over both when set.
    #[arg(short = 'v', long = "verbose", action = clap::ArgAction::Count, global = true)]
    verbose: u8,

    /// Path to a `config.json` file, or its containing directory, to use
    /// instead of the default `<data-dir>/config.json`. Internally this
    /// resolves to a data directory exactly like `--data-dir` does, and is
    /// applied by seeding `BAMBOO_DATA_DIR` for this process (only when that
    /// env var isn't already set — same "explicit env wins" precedent as
    /// `--log-level`/`RUST_LOG`). Boundary: an explicit `--data-dir` (or
    /// `--conn.data-dir`) on a specific subcommand still wins over this,
    /// since it is passed directly rather than through the env fallback.
    #[arg(long = "config", value_name = "PATH", global = true)]
    config: Option<PathBuf>,
}

/// Resolve `--config <PATH>` to a data directory. A directory is used as-is
/// (matches `--data-dir` semantics: the dir that holds `config.json`). A file
/// path (existing or not-yet-created) is anchored on its parent directory,
/// since the data directory — not a bare file path — is what actually gates
/// `config.json` resolution throughout the codebase (see
/// `bamboo_config::paths::resolve_bamboo_dir`).
///
/// A path that doesn't exist is treated as a FILE only when it looks like one
/// (a `.json` extension); anything else is taken as a not-yet-created data
/// DIRECTORY and used as-is — `--data-dir` doesn't require its directory to
/// exist either, and anchoring a nonexistent bare directory on its parent
/// would land one level too high.
fn resolve_config_data_dir(path: &std::path::Path) -> Result<PathBuf, String> {
    if path.is_dir() {
        return Ok(path.to_path_buf());
    }
    let looks_like_file = path.is_file()
        || path
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("json"));
    if !looks_like_file {
        return Ok(path.to_path_buf());
    }
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => Ok(parent.to_path_buf()),
        // A bare filename with no parent component: anchor on the current dir.
        _ => Ok(PathBuf::from(".")),
    }
}

/// `clap` `value_parser` for `broker serve --messages-per-second` /
/// `--message-burst`: rejects `0` with a clear CLI error instead of letting
/// it through and silently falling back to the default deep inside
/// `BrokerLimits` construction (review finding on #491/#53) — an operator
/// passing `0` almost certainly wants a hard error, not a quiet no-op.
fn parse_nonzero_u32(s: &str) -> Result<u32, String> {
    let n: u32 = s.parse().map_err(|e| format!("invalid number: {e}"))?;
    if n == 0 {
        return Err(
            "must be greater than 0 (0 would silently fall back to the default, not enforce \
             a stricter limit)"
                .to_string(),
        );
    }
    Ok(n)
}

#[derive(clap::Args)]
struct ServeArgs {
    /// Port to listen on (overrides config file)
    #[arg(short, long)]
    port: Option<u16>,

    /// Bind address (overrides config file)
    #[arg(short, long)]
    bind: Option<String>,

    /// Data directory (overrides config file)
    #[arg(short, long)]
    data_dir: Option<PathBuf>,

    /// Static files directory (for Docker mode)
    #[arg(short, long)]
    static_dir: Option<PathBuf>,

    /// Number of worker threads (overrides config file)
    #[arg(short, long)]
    workers: Option<usize>,

    /// Require the access password on this listener, including from the local network.
    /// First startup prompts on a terminal or uses a password argument.
    #[arg(long, conflicts_with_all = ["parent_pid", "supervisor_scope_native_confirmation"])]
    require_password: bool,

    /// Set or change the access password before serving. Implies --require-password.
    /// The value is visible in command-line arguments. To provision a secret, use --password-file.
    #[arg(
        long,
        value_name = "PASSWORD",
        conflicts_with_all = ["password_file", "parent_pid", "supervisor_scope_native_confirmation"]
    )]
    password: Option<String>,

    /// Read the initial access password from a UTF-8 file. Implies --require-password.
    /// Once saved, manage the password in Bamboo's Access Password settings.
    #[arg(long, value_name = "PATH", conflicts_with_all = ["parent_pid", "supervisor_scope_native_confirmation"])]
    password_file: Option<PathBuf>,

    /// Exit when this parent process id no longer exists. The Bodhi desktop
    /// shell spawns `bamboo serve` as a sidecar and passes its own PID here, so
    /// the backend shuts down if the shell dies — including via SIGKILL /
    /// force-quit, which run no cleanup. Polled on a dedicated thread, so it is
    /// independent of the async runtime and of how the parent wired our stdio.
    #[arg(long)]
    parent_pid: Option<u32>,

    /// Let Bamboo request its own native confirmation for each exact Supervisor
    /// Project scope change over stdio. Does not grant consent or enable HTTP writes.
    #[arg(long)]
    supervisor_scope_native_confirmation: bool,

    /// Run independently of this terminal. Prints the PID, listening addresses and log paths.
    #[arg(long, conflicts_with_all = ["parent_pid", "supervisor_scope_native_confirmation"])]
    background: bool,

    /// Private startup receipt used by the background launcher.
    #[arg(
        long,
        hide = true,
        conflicts_with_all = ["background", "password", "parent_pid", "supervisor_scope_native_confirmation"]
    )]
    background_ready_file: Option<PathBuf>,
}

#[derive(Subcommand)]
enum AdapterCommand {
    /// Print required and detected versions without installing anything.
    Status,
    /// Fetch or repair the Bamboo-pinned runtime without changing global packages.
    Install {
        #[arg(value_parser=["claude","codex","all"])]
        adapter: String,
    },
}

#[derive(Subcommand)]
enum Commands {
    /// Explicit offline Supervisor Ticket administration.
    Tickets {
        #[command(subcommand)]
        command: bamboo_agent::ticket_cli::TicketCommands,
    },
    /// Start the Bamboo HTTP server
    Serve(ServeArgs),

    /// Serve Agent Client Protocol v1 over stdin and stdout.
    Acp(bamboo_agent::headless::acp::AcpArgs),

    /// Manage provisioned Claude Code and Codex Worker runtimes.
    AcpAdapters {
        /// Bamboo data directory shared with the Worker.
        #[arg(long, global = true)]
        data_dir: Option<PathBuf>,
        #[command(subcommand)]
        command: AdapterCommand,
    },

    /// Full-screen terminal client (TUI) over a running server: chat,
    /// sessions, MCP, schedules, skills and config in one keyboard-driven
    /// interface. If a loopback --server-url is unreachable it offers to
    /// start a local `bamboo serve` (y/n) — see --auto-serve/--no-auto-serve.
    #[command(after_help = "EXAMPLES:\n  \
        # Connect to the default local server (offers to start one if absent)\n  \
        bamboo tui\n\n  \
        # Resume a session, headless-server URL pinned\n  \
        bamboo tui --server-url http://127.0.0.1:9562 --session-id <id>\n\n  \
        # Never offer/auto-start a local server (just warn when unreachable)\n  \
        bamboo tui --no-auto-serve")]
    Tui {
        /// Bamboo server URL. Defaults to the concrete loopback IPv4 (not
        /// `localhost`, which resolves to `::1` first on dual-stack hosts
        /// while the server default-binds `127.0.0.1` only → ECONNREFUSED).
        #[arg(long, default_value = bamboo_tui::DEFAULT_SERVER_URL)]
        server_url: String,

        /// Session ID to resume (optional)
        #[arg(long)]
        session_id: Option<String>,

        /// Model to use
        #[arg(short, long)]
        model: Option<String>,

        /// Colour palette: truecolor (dark), light, system (ANSI), or
        /// no-color. `NO_COLOR` selects no-color when omitted.
        #[arg(long)]
        theme: Option<bamboo_tui::ThemePalette>,

        /// JSON keymap override with per-context bindings, leader sequences,
        /// and unbind support. Invalid maps fall back to safe defaults.
        #[arg(long, value_name = "PATH")]
        keymap: Option<PathBuf>,

        /// If `--server-url` is unreachable and loopback, start a local
        /// `bamboo serve` automatically instead of asking (y/n). No effect for
        /// a remote (non-loopback) `--server-url` — that always just warns.
        #[arg(long, conflicts_with = "no_auto_serve")]
        auto_serve: bool,

        /// Never offer/auto-start a local server, even for an unreachable
        /// loopback `--server-url` — just warn, like a remote URL always does.
        #[arg(long, conflicts_with = "auto_serve")]
        no_auto_serve: bool,
    },

    /// Save a default provider, model, and encrypted API key.
    ///
    /// Interactive by default (prompts for anything not given as a flag). Pass
    /// `--non-interactive` for CI/scripts (then `--provider` + `--api-key` are
    /// required). The key is stored encrypted at rest.
    Init {
        /// Data directory holding config.json (defaults to ~/.bamboo).
        #[arg(long)]
        data_dir: Option<PathBuf>,

        /// Provider to configure: anthropic | openai | gemini. Prompted if omitted.
        #[arg(long)]
        provider: Option<String>,

        /// API key. Prompted (visible) if omitted in interactive mode.
        #[arg(long)]
        api_key: Option<String>,

        /// Default chat model ID. Required for a new custom endpoint.
        #[arg(long)]
        model: Option<String>,

        /// Save a custom HTTP(S) API base URL, including its version path (for example /v1).
        #[arg(long, value_name = "URL")]
        base_url: Option<String>,

        /// Overwrite an existing provider key without prompting.
        #[arg(long)]
        force: bool,

        /// Never prompt; fail if a required value is missing (CI-safe).
        #[arg(long)]
        non_interactive: bool,
    },

    /// Diagnose the local install: default model, provider credential, and
    /// whether a server is reachable. Exits non-zero if a blocking problem is found.
    Doctor {
        /// Data directory holding config.json (defaults to ~/.bamboo).
        #[arg(long)]
        data_dir: Option<PathBuf>,

        /// Verify the selected provider and model with a short inference request.
        #[arg(long)]
        probe: bool,
    },

    /// Show (or set) Bamboo configuration.
    Config {
        /// Set a single config value, e.g.
        /// `config set providers.anthropic.api_key sk-ant-...`.
        #[command(subcommand)]
        action: Option<ConfigAction>,

        /// Show config file path
        #[arg(short, long)]
        path: bool,

        /// Show sensitive values (API keys, etc.)
        #[arg(long)]
        show_secrets: bool,
    },

    /// Generate a shell completion script. Pipe it to your shell's completion dir,
    /// e.g. `bamboo completions zsh > ~/.zfunc/_bamboo`.
    Completions {
        /// Target shell.
        #[arg(value_enum)]
        shell: clap_complete::Shell,
    },

    /// Run as a sub-agent worker process (spawned by a parent bamboo server).
    ///
    /// Reads a ProvisionSpec JSON document from stdin (the parent writes it and
    /// closes the pipe), self-registers into the discovery fabric, and serves
    /// one run over a loopback WebSocket. Not intended for interactive use.
    #[command(name = "subagent-worker", hide = true)]
    SubagentWorker {
        /// Print the non-secret worker capability document and exit without
        /// reading a provision spec. Used by a parent before authority-bearing
        /// typed read-only provisioning.
        #[arg(long, hide = true)]
        print_capabilities: bool,
    },

    /// Internal Codex command-auth helper. The token stays in a Bamboo-owned
    /// 0600 file for command-backed ACP provider credentials.
    #[command(name = "codex-provider-token", hide = true)]
    CodexProviderToken { path: PathBuf },

    /// Run a sub-agent actor from the terminal (spawns the real worker
    /// process + WebSocket chain against your configured providers).
    Actor {
        #[command(subcommand)]
        command: ActorCommands,
    },

    /// Run the standalone sub-agent message broker: a WebSocket bus over durable
    /// per-session mailboxes. The orchestrator and its workers (local subprocess,
    /// Docker, or SSH/remote) connect here to exchange ask/reply traffic.
    Broker {
        #[command(subcommand)]
        command: BrokerCommands,
    },

    /// Run a broker-connected agent: connect to a central broker and answer
    /// Ask/Task (query/steer) for this agent's mailbox. Deploy locally, in
    /// Docker, or on a remote host — it only needs `--broker` + `--token`.
    #[command(name = "broker-agent")]
    BrokerAgent {
        #[command(subcommand)]
        command: BrokerAgentCommands,
    },

    /// Probe a running server's health endpoint. Exits non-zero if it is
    /// unreachable or reports unhealthy — usable as a readiness check.
    Health {
        #[command(flatten)]
        conn: ConnArgs,
    },

    /// One-screen overview of a running server: address, health, session counts.
    Status {
        #[command(flatten)]
        conn: ConnArgs,
    },

    /// List sessions on a running server (stop one with `bamboo stop <id>`).
    Sessions {
        #[command(flatten)]
        conn: ConnArgs,
    },

    /// Stop a running agent session's loop by id (POST /api/v1/stop/{id}).
    Stop {
        /// Session id to stop.
        session_id: String,
        #[command(flatten)]
        conn: ConnArgs,
    },

    /// Answer a session's pending question (permission gate / clarification)
    /// from the terminal (POST /api/v1/respond/{id}). Answering resumes the
    /// blocked run server-side — handy for a headless/scheduled run that is
    /// waiting on input. Use --pending to view the question first.
    #[command(after_help = "EXAMPLES:\n  \
        # See what a blocked session is asking\n  \
        bamboo respond <session-id> --pending\n\n  \
        # Answer it (the run resumes server-side)\n  \
        bamboo respond <session-id> \"Yes\"")]
    Respond {
        /// Session id with the pending question.
        session_id: String,

        /// The answer — one of the offered options, or free text when the
        /// question allows custom input. Omit it with --pending to only view
        /// the question.
        #[arg(required_unless_present = "pending", conflicts_with = "pending")]
        answer: Option<String>,

        /// Show the pending question (text + options) instead of answering.
        #[arg(long)]
        pending: bool,

        /// With --pending: print the raw JSON response instead of pretty text.
        #[arg(long, requires = "pending")]
        json: bool,

        #[command(flatten)]
        conn: ConnArgs,
    },

    /// Per-session lifecycle verbs on a running server (list with
    /// `bamboo sessions`).
    Session {
        #[command(subcommand)]
        command: SessionCommands,
    },

    /// Print a session's message transcript from a running server
    /// (GET /api/v1/history/{id}). Handy to review a headless `-p` run's log.
    History {
        /// Session id to show.
        session_id: String,
        #[command(flatten)]
        conn: ConnArgs,
    },

    /// Manage schedules (timed tasks) on a running server (/api/v1/schedules).
    /// The scheduler creates a fresh session per fire and auto-executes its
    /// task prompt.
    Schedules {
        #[command(subcommand)]
        command: SchedulesCommands,
    },

    /// Inspect the skill surface the agent would load (offline read of
    /// `<data_dir>/skills`; no running server required).
    Skills {
        #[command(subcommand)]
        command: SkillsCommands,
    },

    /// Manage MCP servers: `list` is an offline read of `config.json`; the
    /// other verbs (`status`/`connect`/`disconnect`/`refresh`/`tools`/`add`/
    /// `remove`) talk to a running `bamboo serve` instance.
    Mcp {
        #[command(subcommand)]
        command: McpCommands,
    },

    /// Manage plugins on a running server or inspect retained directories offline.
    Plugin {
        #[command(subcommand)]
        command: PluginCommands,
    },
}

#[derive(Subcommand)]
enum SessionCommands {
    /// Show one session's detail (GET /api/v1/sessions/{id}): title, model,
    /// running state, pending question, message count, placement.
    Show {
        /// Session id to show.
        session_id: String,

        /// Print the raw JSON response instead of the pretty summary.
        #[arg(long)]
        json: bool,

        #[command(flatten)]
        conn: ConnArgs,
    },

    /// Delete a session permanently (DELETE /api/v1/sessions/{id}). Cancels
    /// any running execution first. Asks for confirmation unless --yes.
    Delete {
        /// Session id to delete.
        session_id: String,

        /// Skip the confirmation prompt (required for scripts / non-TTY use).
        #[arg(short = 'y', long)]
        yes: bool,

        #[command(flatten)]
        conn: ConnArgs,
    },
}

#[derive(Subcommand)]
enum SkillsCommands {
    /// List discovered skills (id, name, description).
    List {
        /// Data directory holding config.json + skills/ (defaults to ~/.bamboo).
        #[arg(long)]
        data_dir: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum McpCommands {
    /// List configured MCP servers (id, enabled, transport, name) — offline
    /// read of `config.json`; no running server required.
    List {
        /// Data directory holding config.json (defaults to ~/.bamboo).
        #[arg(long)]
        data_dir: Option<PathBuf>,
    },

    /// Live status from a running server: connection state, tool counts and
    /// last errors per server (GET /api/v1/mcp/servers).
    Status {
        #[command(flatten)]
        conn: ConnArgs,

        /// Print the raw JSON response instead of a table.
        #[arg(long)]
        json: bool,
    },

    /// Enable and (re)connect a configured server on a running instance
    /// (POST /api/v1/mcp/servers/{id}/connect).
    Connect {
        /// Server id (see `bamboo mcp status`).
        name: String,
        #[command(flatten)]
        conn: ConnArgs,
    },

    /// Disable and disconnect a server on a running instance
    /// (POST /api/v1/mcp/servers/{id}/disconnect).
    Disconnect {
        /// Server id (see `bamboo mcp status`).
        name: String,
        #[command(flatten)]
        conn: ConnArgs,
    },

    /// Re-list tools from one server, or from every enabled server when no id
    /// is given (POST /api/v1/mcp/servers/{id}/refresh).
    Refresh {
        /// Server id; omit to refresh every enabled server.
        name: Option<String>,
        #[command(flatten)]
        conn: ConnArgs,
    },

    /// List the tools a server exposes, or every server's tools when no id is
    /// given (GET /api/v1/mcp/servers/{id}/tools, GET /api/v1/mcp/tools).
    Tools {
        /// Server id; omit for all servers.
        name: Option<String>,
        #[command(flatten)]
        conn: ConnArgs,

        /// Print the raw JSON response instead of a table.
        #[arg(long)]
        json: bool,
    },

    /// Add (or overwrite) a server from a raw JSON payload passed through to
    /// POST /api/v1/mcp/servers. Accepts the mainstream flat shape
    /// (`{"id": "...", "command": "..."}` / `{"id": "...", "url": "..."}`)
    /// or Bamboo's internal shape, exactly like the HTTP API.
    Add {
        /// Path to a JSON file with the server config, or `-` to read stdin.
        #[arg(long = "json", value_name = "FILE|-")]
        json: String,
        #[command(flatten)]
        conn: ConnArgs,
    },

    /// Stop and delete a server (DELETE /api/v1/mcp/servers/{id}). Asks for
    /// confirmation unless --yes (a removed server can be re-added with
    /// `bamboo mcp add`).
    Remove {
        /// Server id (see `bamboo mcp status`).
        name: String,

        /// Skip the confirmation prompt.
        #[arg(long, short = 'y')]
        yes: bool,

        #[command(flatten)]
        conn: ConnArgs,
    },
}

#[derive(Subcommand)]
enum PluginCommands {
    /// Inspect retained plugin directories offline. Never deletes or changes files.
    Retained {
        /// Local Bamboo data directory containing plugins/.
        #[arg(long, value_name = "DIR")]
        data_dir: Option<PathBuf>,
        /// Emit a machine-readable report.
        #[arg(long)]
        json: bool,
    },

    /// Install a plugin from `npm:@scope/name@version`, a directory, a `.tar.gz`/`.tgz`/
    /// `.zip` archive, or an `http(s)://` URL (source kind auto-detected from
    /// the argument) — `POST /api/v1/plugins/install`. Fails if the plugin id
    /// is already installed; use `bamboo plugin update` for that case.
    ///
    /// A URL source is checked against three trust layers: a host allowlist
    /// (`--allow-untrusted-host` opts out), an ed25519 publisher signature
    /// (`--allow-unsigned` opts out), and a checksum (`--sha256` pins it, or
    /// `--allow-unverified` opts out — waived automatically when the bundle
    /// is signature-verified).
    /// Official npm packages include the signed bundle and platform binaries.
    /// Bamboo downloads and verifies them without running package scripts.
    #[command(after_help = "EXAMPLES:\n  \
        # From a local directory (development)\n  \
        bamboo plugin install ./my-plugin\n\n  \
        # From a packaged archive\n  \
        bamboo plugin install ./my-plugin.tar.gz\n\n  \
        # Official plugins from npm\n  \
        bamboo plugin install npm:@bigduu/nova@0.3.8\n  \
        bamboo plugin install npm:@bigduu/jiandu-plugin@0.9.0\n\n  \
        # From a URL, pinned by the bundle's sha256 (checksum layer only)\n  \
        bamboo plugin install https://example.com/my-plugin.tar.gz \\\n    \
        --sha256 3a7bd3e2360a3d29eea436fcfb7e44c735d117c42d1c1835420b6b9942dd4f1 \\\n    \
        --allow-untrusted-host --allow-unsigned\n\n  \
        # From an untrusted host, explicitly accepting the risk\n  \
        bamboo plugin install https://example.com/my-plugin.tar.gz \\\n    \
        --allow-untrusted-host --allow-unsigned --allow-unverified\n\n  \
        # Same as above, all at once (dev / self-hosted / custom setups only)\n  \
        bamboo plugin install https://example.com/my-plugin.tar.gz --insecure")]
    Install {
        /// An exact `npm:@scope/name@version`, a directory, a local archive or an
        /// `http(s)://` URL — the source kind is auto-detected.
        source: String,

        /// Expected sha256 (hex) of the downloaded plugin BUNDLE (the
        /// `plugin.json`, or the archive containing it) fetched from a URL
        /// source. Only valid with a URL source; the server rejects a
        /// mismatch before unpacking anything. Without this, a URL install
        /// also needs `--allow-unverified` (unless the bundle is
        /// signature-verified, which satisfies this on its own). Honored even
        /// alongside `--insecure`: a supplied sha256 is a check you opted
        /// INTO, so it is still verified (a mismatch still refuses the
        /// install) — `--insecure` only turns default-required checks off.
        #[arg(long, value_name = "HEX")]
        sha256: Option<String>,

        /// Explicit opt-out: install from a URL with no bundle checksum
        /// verification. Only valid with a URL source. Use only when you
        /// trust the URL/host and have no sha256 to pin — the server logs a
        /// warning for every unverified install.
        #[arg(long)]
        allow_unverified: bool,

        /// Explicit opt-out: install from a URL whose host is not in
        /// `plugin_trust.trusted_hosts`. Only valid with a URL source. The server
        /// refuses BEFORE fetching unless this is set.
        #[arg(long)]
        allow_untrusted_host: bool,

        /// Explicit opt-out: install a bundle that is unsigned, or whose
        /// `.sig` does not verify against any key in
        /// `plugin_trust.trusted_keys` (config.json; defaults to nova's
        /// official signing key). Only valid with a URL source.
        #[arg(long)]
        allow_unsigned: bool,

        /// Skip ALL plugin trust checks (host allowlist, signature,
        /// checksum) for this install — use only for sources you fully
        /// trust; equivalent to --allow-untrusted-host --allow-unsigned
        /// --allow-unverified. Only valid with a URL source. A `--sha256`
        /// passed alongside this is still verified (this flag only turns
        /// checks OFF, never off a check you opted into). The server logs a
        /// prominent warning naming the source for every insecure install and
        /// records it in provenance (see `bamboo plugin list --json`).
        #[arg(long)]
        insecure: bool,

        #[command(flatten)]
        conn: ConnArgs,
    },

    /// List installed plugins (id, version, status, registered capability
    /// counts, source) — `GET /api/v1/plugins`.
    List {
        #[command(flatten)]
        conn: ConnArgs,

        /// Print the raw JSON response instead of a table.
        #[arg(long)]
        json: bool,
    },

    /// Uninstall a plugin: stops/removes its registered MCP servers, prompt
    /// presets and workflow files, then deletes its plugin directory
    /// (`DELETE /api/v1/plugins/{id}`). Asks for confirmation unless --yes.
    Remove {
        /// Plugin id (see `bamboo plugin list`).
        id: String,

        /// Skip the confirmation prompt.
        #[arg(long, short = 'y')]
        yes: bool,

        #[command(flatten)]
        conn: ConnArgs,
    },

    /// Upgrade an installed plugin to a new source (same auto-detect as
    /// `install`) — `POST /api/v1/plugins/{id}/update`. Drops capabilities the
    /// new version no longer declares before registering the new set.
    Update {
        /// Plugin id (see `bamboo plugin list`).
        id: String,

        /// An exact `npm:@scope/name@version`, a directory, a local archive or an
        /// `http(s)://` URL — the source kind is auto-detected.
        source: String,

        /// Expected sha256 (hex) of the downloaded plugin BUNDLE (the
        /// `plugin.json`, or the archive containing it) fetched from a URL
        /// source. Only valid with a URL source; the server rejects a
        /// mismatch before unpacking anything. Without this, a URL source
        /// also needs `--allow-unverified` (unless the bundle is
        /// signature-verified, which satisfies this on its own). Honored even
        /// alongside `--insecure` — see that flag's doc.
        #[arg(long, value_name = "HEX")]
        sha256: Option<String>,

        /// Explicit opt-out: update from a URL with no bundle checksum
        /// verification. Only valid with a URL source.
        #[arg(long)]
        allow_unverified: bool,

        /// Explicit opt-out: update from a URL whose host is not in
        /// `plugin_trust.trusted_hosts`. Only valid with a URL source.
        #[arg(long)]
        allow_untrusted_host: bool,

        /// Explicit opt-out: update from a bundle that is unsigned or not
        /// signed by a key in `plugin_trust.trusted_keys`. Only valid with a
        /// URL source.
        #[arg(long)]
        allow_unsigned: bool,

        /// Skip ALL plugin trust checks (host allowlist, signature,
        /// checksum) for this update — use only for sources you fully trust;
        /// equivalent to --allow-untrusted-host --allow-unsigned
        /// --allow-unverified. Only valid with a URL source. A `--sha256`
        /// passed alongside this is still verified. The server logs a
        /// prominent warning naming the source and records it in provenance.
        #[arg(long)]
        insecure: bool,

        #[command(flatten)]
        conn: ConnArgs,
    },
}

#[derive(Subcommand)]
enum SchedulesCommands {
    /// List schedules (id, name, trigger, enabled, next/last run).
    List {
        /// Print the raw server response as pretty JSON instead of a table.
        #[arg(long)]
        json: bool,

        #[command(flatten)]
        conn: ConnArgs,
    },

    /// Show one schedule in detail (definition, state counters, run config).
    Show {
        /// Schedule id to show.
        schedule_id: String,

        /// Print the schedule as pretty JSON instead of the detail view.
        #[arg(long)]
        json: bool,

        #[command(flatten)]
        conn: ConnArgs,
    },

    /// Create a schedule. Give exactly one trigger: --cron, --every, --daily —
    /// or --json for a raw create payload (full schema: weekly/monthly
    /// triggers, misfire/overlap policies, start/end window, ...).
    #[command(group(
        clap::ArgGroup::new("trigger")
            .required(true)
            .args(["cron", "every", "daily", "json"])
    ))]
    #[command(after_help = "EXAMPLES:\n  \
        # Every day at 09:00 (server timezone unless --timezone)\n  \
        bamboo schedules create --name standup --daily 09:00 \\\n    \
        --prompt \"summarize yesterday's commits\" --timezone Asia/Shanghai\n\n  \
        # Cron trigger (seconds-first expression), pinned model + workspace\n  \
        bamboo schedules create --name nightly --cron '0 0 2 * * *' \\\n    \
        --prompt \"run the test suite and report\" \\\n    \
        --model anthropic:claude-sonnet-4 --workspace /path/to/repo\n\n  \
        # Full-fidelity raw payload (POST /api/v1/schedules body)\n  \
        bamboo schedules create --json schedule.json\n  \
        cat schedule.json | bamboo schedules create --json -")]
    Create {
        /// Schedule name.
        #[arg(long, required_unless_present = "json")]
        name: Option<String>,

        /// Cron trigger: a seconds-first cron expression,
        /// e.g. '0 30 9 * * *' = every day at 09:30:00.
        #[arg(long, value_name = "EXPR")]
        cron: Option<String>,

        /// Interval trigger: fire every N seconds.
        #[arg(long, value_name = "SECONDS")]
        every: Option<u64>,

        /// Daily trigger at a wall-clock time, e.g. '09:30' or '09:30:15'.
        #[arg(long, value_name = "HH:MM[:SS]")]
        daily: Option<String>,

        /// Task prompt: each fire creates a fresh session with this user
        /// message and auto-executes it.
        #[arg(long, required_unless_present = "json")]
        prompt: Option<String>,

        /// Model as 'provider:model' for the fired sessions (defaults to the
        /// server's configured schedule model).
        #[arg(long)]
        model: Option<String>,

        /// Working directory for the fired sessions' file tools.
        #[arg(long)]
        workspace: Option<String>,

        /// IANA timezone for wall-clock triggers, e.g. 'Asia/Shanghai'
        /// (defaults to the server's timezone handling).
        #[arg(long)]
        timezone: Option<String>,

        /// Create the schedule disabled (it won't fire until enabled).
        #[arg(long)]
        disabled: bool,

        /// Raw CreateScheduleRequest JSON: a FILE path or '-' for stdin,
        /// POSTed verbatim. Conflicts with the flag-based fields.
        #[arg(
            long,
            value_name = "FILE|-",
            conflicts_with_all = ["name", "prompt", "model", "workspace", "timezone", "disabled"]
        )]
        json: Option<String>,

        #[command(flatten)]
        conn: ConnArgs,
    },

    /// Delete a schedule (asks for confirmation unless --yes).
    Delete {
        /// Schedule id to delete.
        schedule_id: String,

        /// Skip the confirmation prompt.
        #[arg(long, short = 'y')]
        yes: bool,

        #[command(flatten)]
        conn: ConnArgs,
    },

    /// Trigger a schedule to run now (POST /api/v1/schedules/{id}/run).
    Run {
        /// Schedule id to run.
        schedule_id: String,

        #[command(flatten)]
        conn: ConnArgs,
    },

    /// Show a schedule's run history (status, timings, session ids).
    Runs {
        /// Schedule id whose runs to list.
        schedule_id: String,

        /// Print the raw server response as pretty JSON instead of a table.
        #[arg(long)]
        json: bool,

        #[command(flatten)]
        conn: ConnArgs,
    },
}

/// Connection options shared by the admin subcommands (`health` / `status` /
/// `sessions` / `session` / `stop` / `respond` / `history`). Resolves which
/// running server to talk to.
#[derive(clap::Args, Clone)]
struct ConnArgs {
    /// Full base URL of the server, e.g. `http://127.0.0.1:9562`.
    /// Overrides `--port` / `--data-dir`.
    #[arg(long)]
    server_url: Option<String>,

    /// Server port (defaults to the configured port, normally 9562).
    #[arg(long)]
    port: Option<u16>,

    /// Data dir holding config.json, to resolve the port/bind (defaults to ~/.bamboo).
    #[arg(long)]
    data_dir: Option<PathBuf>,
}

impl From<ConnArgs> for bamboo_agent::admin_cli::ConnArgs {
    fn from(c: ConnArgs) -> Self {
        bamboo_agent::admin_cli::ConnArgs {
            server_url: c.server_url,
            port: c.port,
            data_dir: c.data_dir,
        }
    }
}

#[derive(Subcommand)]
enum ConfigAction {
    /// Set a single config value by dotted key.
    ///
    /// Secret-aware keys (stored encrypted at rest):
    ///   provider
    ///   providers.<anthropic|openai|gemini|bodhi>.api_key
    ///   providers.<anthropic|openai|gemini>.model
    ///   provider_instances.<id>.api_key
    ///   notifications.ntfy.token / notifications.bark.device_key
    ///
    /// Any other key is a generic validated dot-path into config.json
    /// (e.g. `server.port 9563`, `features.provider_model_ref true`,
    /// `tools.disabled '["exec_command"]'`). The value is parsed as JSON when it
    /// parses, else taken as a string; unknown keys and type mismatches are
    /// rejected before anything is written. `proxy_auth.*` and `*_encrypted`
    /// keys cannot be set here.
    Set {
        /// Dotted config key, e.g. `providers.anthropic.api_key`.
        key: String,
        /// Value to store (JSON or plain string).
        value: String,
        /// Data directory holding config.json (defaults to ~/.bamboo).
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Validate and preview the resulting change without writing.
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Subcommand)]
enum BrokerCommands {
    /// Serve the broker on a WebSocket endpoint until terminated.
    #[command(after_help = "EXAMPLES:\n  \
        # Local-only broker (loopback), token from the env var\n  \
        BAMBOO_BROKER_TOKEN=secret bamboo broker serve\n\n  \
        # Accept remote / containerized workers on all interfaces\n  \
        bamboo broker serve --bind 0.0.0.0:9600 --token secret\n\n  \
        # wss:// for cross-network deployment (#48) — PEM cert/key pair\n  \
        bamboo broker serve --bind 0.0.0.0:9600 --token secret \\\n    \
        --cert /etc/bamboo/broker.crt --key /etc/bamboo/broker.key")]
    Serve {
        /// Bind address. Use `0.0.0.0:9600` to accept connections from remote /
        /// containerized workers; `127.0.0.1:9600` for local-only.
        #[arg(long, default_value = "127.0.0.1:9600")]
        bind: String,

        /// Bearer token every client must present in its `Hello` frame. Falls
        /// back to the `BAMBOO_BROKER_TOKEN` env var; required (no default, so a
        /// broker is never accidentally unauthenticated).
        #[arg(long)]
        token: Option<String>,

        /// Read a bounded scoped-peer startup policy from stdin. No global
        /// token fallback; strict mailboxes use a separate scoped namespace.
        #[arg(long, conflicts_with = "token")]
        peer_policy_stdin: bool,

        /// Durable mailbox storage root. Defaults to `<bamboo_dir>/broker`.
        #[arg(long)]
        root: Option<PathBuf>,

        /// PEM certificate for `wss://` (#48). Requires `--key`; both present
        /// switches the listener from plaintext `ws://` to TLS-terminated
        /// `wss://` — the bearer token and all mailbox traffic (including
        /// proxied MCP tool arguments) are otherwise sent in the clear, which
        /// is fine on loopback but unsafe across a network. Omit both for the
        /// unchanged plaintext default.
        #[arg(long, requires = "key")]
        cert: Option<PathBuf>,

        /// PEM private key for `wss://` (#48). Requires `--cert`.
        #[arg(long, requires = "cert")]
        key: Option<PathBuf>,

        /// Max concurrent WebSocket connections (#53 DoS defense). Beyond
        /// this, new connections are dropped immediately. Default is
        /// sized with headroom for 200 concurrent actor activations and their
        /// split control/event/MCP connections.
        #[arg(long, default_value_t = bamboo_broker::BrokerLimits::default().max_connections)]
        max_connections: usize,

        /// Sustained per-connection `Deliver`-frame rate, frames/sec (#53).
        /// Exceeding it delays (not disconnects) the connection. Default is
        /// well above a single live event-streaming Run's normal rate. Must
        /// be nonzero — `0` is rejected outright rather than silently
        /// falling back to the default, since a `0` is almost certainly a
        /// misconfiguration (an operator trying to be maximally strict, or a
        /// scripting bug), not an intentional "block everything".
        #[arg(long, default_value_t = bamboo_broker::BrokerLimits::default().messages_per_second.get(), value_parser = parse_nonzero_u32)]
        messages_per_second: u32,

        /// Burst allowance layered on `--messages-per-second` (#53). Must be
        /// nonzero (see `--messages-per-second`).
        #[arg(long, default_value_t = bamboo_broker::BrokerLimits::default().message_burst.get(), value_parser = parse_nonzero_u32)]
        message_burst: u32,

        /// Max pending (undelivered-or-unacked) messages a single session's
        /// mailbox may hold before `deliver` starts refusing more (#53) — a
        /// backlog cap against a flood aimed at an offline/never-draining
        /// mailbox.
        #[arg(long, default_value_t = bamboo_broker::DEFAULT_MAX_PENDING_PER_MAILBOX)]
        max_pending_per_mailbox: usize,
    },
}

#[derive(Subcommand)]
enum BrokerAgentCommands {
    /// Connect to a broker and serve this agent's mailbox until terminated.
    #[command(after_help = "EXAMPLES:\n  \
        # Self-resolving worker: connect, answer Ask/Task for its mailbox\n  \
        bamboo broker-agent serve --broker ws://broker-host:9600 --token secret \\\n    \
        --id summarizer-1 --role summarizer --model anthropic:claude-sonnet-4\n\n  \
        # Boot from a parent-provided ProvisionSpec (deploy path)\n  \
        bamboo broker-agent serve --broker ws://host:9600 --token secret --id w1 --spec-stdin")]
    Serve {
        /// Broker WebSocket endpoint, e.g. `ws://broker-host:9600`.
        #[arg(long)]
        broker: String,

        /// Bearer token (falls back to the `BAMBOO_BROKER_TOKEN` env var).
        #[arg(long)]
        token: Option<String>,

        /// This agent's mailbox key / session id — how it is addressed.
        #[arg(long)]
        id: String,

        /// Optional role/profile label.
        #[arg(long)]
        role: Option<String>,

        /// Optional model `provider:model` (real mode).
        #[arg(long)]
        model: Option<String>,

        /// Optional workspace directory for file tools (real mode).
        #[arg(long)]
        workspace: Option<String>,

        /// Use the dependency-free echo executor (no LLM) — for smoke tests.
        #[arg(long)]
        echo: bool,

        /// Proxy all MCP tool calls to this orchestrator id over the broker
        /// (host-bound MCP servers run only there).
        #[arg(long = "mcp-proxy")]
        mcp_proxy: Option<String>,

        /// Read a parent-resolved `ProvisionSpec` (model/creds/MCP/identity/bus)
        /// from stdin instead of self-resolving from this host's local config.
        /// The orchestrator pipes it on deploy — the same bootstrap a local
        /// subprocess worker already gets. When set, --model/--workspace/--mcp-proxy
        /// are ignored (the spec is authoritative).
        #[arg(long = "spec-stdin")]
        spec_stdin: bool,

        /// Join a scoped WSS scheduling pool using this machine's model.
        /// Enforce per-run Host permission policies on a dedicated checkout.
        #[arg(long, requires_all = ["workspace", "role"], conflicts_with_all = ["echo","spec_stdin","spec_file","mcp_proxy"])]
        scoped_worker: bool,

        /// Internal owner-supervised pairing. The credential arrives over
        /// stdin; losing the supervisor ends this worker's authority.
        #[arg(long, hide = true, requires = "scoped_worker", conflicts_with = "token",
            value_parser = ["plan", "default", "accept_edits", "bypass"])]
        paired_mode: Option<String>,

        /// Print the non-secret worker capability document and exit before
        /// reading a provision spec or connecting to the broker.
        #[arg(long, hide = true)]
        print_capabilities: bool,

        /// Like --spec-stdin, but read the spec from this FILE (a remote deployer
        /// uploads it next to the binary). Takes precedence over --spec-stdin.
        #[arg(long = "spec-file")]
        spec_file: Option<String>,

        /// PEM CA cert to trust for a `wss://` broker with a self-signed cert
        /// (#48), instead of the OS native root store. Omit for a CA-signed
        /// cert (Let's Encrypt, etc.) or a self-signed cert whose CA is
        /// already installed in the OS trust store — both work with no flag.
        #[arg(long = "tls-ca-cert")]
        tls_ca_cert: Option<String>,
    },
}

#[derive(Subcommand)]
enum ActorCommands {
    /// Spawn an actor, give it a task, and stream its events live.
    #[command(after_help = "EXAMPLES:\n  \
        # Spawn an actor on a specific model and stream its events\n  \
        bamboo actor run \"summarize ./notes.md\" -m anthropic:claude-sonnet-4\n\n  \
        # No-key transport smoke test (echo executor)\n  \
        bamboo actor run \"ping\" --echo")]
    Run {
        /// The task / prompt for the actor.
        prompt: String,

        /// Model as 'provider:model' (or a bare model id on the default
        /// provider). Defaults to defaults.sub_agent, then defaults.chat.
        #[arg(short, long)]
        model: Option<String>,

        /// Role label published in the discovery record.
        #[arg(long, default_value = "cli")]
        role: String,

        /// Working directory for the actor (defaults to the current dir).
        #[arg(short, long)]
        workspace: Option<PathBuf>,

        /// Data directory holding config.json (defaults to ~/.bamboo).
        #[arg(short, long)]
        data_dir: Option<PathBuf>,

        /// Use the dependency-free echo executor (no LLM, no key needed) to
        /// smoke-test the whole actor chain.
        #[arg(long)]
        echo: bool,

        /// Print raw event JSON instead of pretty streaming.
        #[arg(long)]
        raw: bool,
    },

    /// Become a long-running service agent: announce into the local discovery
    /// fabric and serve calls until Ctrl-C (one isolated session per call).
    #[command(after_help = "EXAMPLES:\n  \
        # Announce a local service agent others can discover by role\n  \
        bamboo actor serve --role summarizer\n\n  \
        # Remotely reachable over wss:// with a bearer token\n  \
        bamboo actor serve --role summarizer --bind 0.0.0.0:8443 \\\n    \
        --tls --cert-file cert.pem --key-file key.pem --token secret")]
    Serve {
        /// Role to announce (how others find you), e.g. "summarizer".
        #[arg(long, default_value = "service")]
        role: String,

        /// Stable agent id; defaults to '<role>-<short-uuid>'.
        #[arg(long)]
        id: Option<String>,

        /// Model as 'provider:model'; defaults to defaults.sub_agent/chat.
        #[arg(short, long)]
        model: Option<String>,

        /// Working directory for the agent (defaults to the current dir).
        #[arg(short, long)]
        workspace: Option<PathBuf>,

        /// Data directory holding config.json (defaults to ~/.bamboo).
        #[arg(short, long)]
        data_dir: Option<PathBuf>,

        /// Serve the echo executor (no LLM) — for smoke tests.
        #[arg(long)]
        echo: bool,

        /// Address to bind for a remotely-reachable worker, e.g.
        /// '0.0.0.0:8443'. Omit for the loopback ephemeral-port default
        /// (remote-actor-plan P1, #181).
        #[arg(long)]
        bind: Option<std::net::SocketAddr>,

        /// Terminate TLS ('wss://'). Requires --cert-file and --key-file.
        #[arg(long)]
        tls: bool,

        /// PEM certificate chain for --tls.
        #[arg(long)]
        cert_file: Option<PathBuf>,

        /// PEM private key for --tls.
        #[arg(long)]
        key_file: Option<PathBuf>,

        /// Bearer token a connecting parent must present on the WS handshake.
        /// Omit to accept any client (loopback default).
        #[arg(long)]
        token: Option<String>,
    },

    /// List actors currently discoverable in the local fabric.
    List,

    /// Discover a service agent (by id, or first match by role) and send it a task.
    #[command(after_help = "EXAMPLES:\n  \
        # Send a task to a discovered service agent (by role or exact id)\n  \
        bamboo actor call summarizer \"summarize ./notes.md\"")]
    Call {
        /// Agent id (exact) or role (first live match).
        agent: String,

        /// The task / prompt to send.
        prompt: String,

        /// Print raw event JSON instead of pretty streaming.
        #[arg(long)]
        raw: bool,
    },
}

fn requested_log_level(log_level: Option<&str>, verbose: u8) -> Option<&str> {
    log_level.or(match verbose {
        0 => None,
        1 => Some("debug"),
        _ => Some("trace"),
    })
}

fn log_level_to_seed(rust_log_is_set: bool, requested_level: Option<&str>) -> Option<&str> {
    if rust_log_is_set {
        None
    } else {
        requested_level
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SubagentWorkerProcessAction {
    Return,
    HardExit(i32),
}

/// A dedicated subagent worker must not fall through Tokio runtime
/// teardown after a fatal serve error: an async handler may still be inside
/// synchronous, non-yielding code that `JoinHandle::abort` cannot interrupt.
/// `process::exit` bypasses runtime Drop and is deliberately confined to this
/// hidden worker subcommand, never the reusable broker library.
fn subagent_worker_process_action(
    result: &std::result::Result<(), String>,
) -> SubagentWorkerProcessAction {
    if result.is_ok() {
        SubagentWorkerProcessAction::Return
    } else {
        SubagentWorkerProcessAction::HardExit(1)
    }
}

fn main() {
    #[cfg(target_os = "macos")]
    {
        if let Err(reason) = bamboo_agent::server::browser::init_native_browser_host() {
            eprintln!("{reason}");
            std::process::exit(2);
        }
        let socket = std::env::var_os("BODHI_CEF_SOCKET");
        let token = std::env::var_os("BODHI_CEF_TOKEN");
        // Remove both values before creating the runtime, child tools or plugins.
        std::env::remove_var("BODHI_CEF_SOCKET");
        std::env::remove_var("BODHI_CEF_TOKEN");
        if socket.is_some() || token.is_some() {
            bamboo_agent::server::browser::init_native_cef(
                socket.unwrap_or_default(),
                token.unwrap_or_default(),
            );
        }
        if std::env::args_os()
            .skip(1)
            .eq([std::ffi::OsStr::new("--managed-browser-cef-protocol")])
        {
            println!("1");
            return;
        }
    }
    // Consume the session credential before the runtime, workers or plugins
    // start. Only explicitly provisioned clients should inherit this key.
    if let Some(key) = std::env::var_os("BAMBOO_MINILM_KEY") {
        std::env::remove_var("BAMBOO_MINILM_KEY");
        if let Ok(key) = key.into_string() {
            bamboo_agent::server::init_minilm_session(key);
        }
    }
    if let Some(code) = bamboo_agent::acp_worker::codex::inherited_launcher_entry() {
        std::process::exit(code);
    }
    let mut arguments = std::env::args_os().skip(1);
    if arguments.next().as_deref() == Some(std::ffi::OsStr::new("--managed-update-protocol"))
        && arguments.next().is_none()
    {
        println!("1");
        return;
    }
    if let Some(code) = bamboo_agent::server::tailscale_serve_helper_entry() {
        std::process::exit(code);
    }
    // AppKit's views run on the initial main thread in a UI-only own-executable
    // helper. It cannot initialize configuration, AppState, sockets or model work.
    if let Some(code) = bamboo_agent::server::native_scope_confirmation_helper_entry() {
        std::process::exit(code);
    }
    // Session deserialization can run on Actix's own Rust worker threads as
    // well as Tokio workers. Establish one process-wide thread-stack floor
    // before either runtime can spawn threads, preserving a larger operator
    // setting. The Tokio builder's explicit size alone does not cover Actix.
    const MIN_PROCESS_THREAD_STACK: usize = 8 * 1024 * 1024;
    let requested_stack = std::env::var("RUST_MIN_STACK")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0);
    let thread_stack = requested_stack.max(MIN_PROCESS_THREAD_STACK);
    if requested_stack < MIN_PROCESS_THREAD_STACK {
        std::env::set_var("RUST_MIN_STACK", thread_stack.to_string());
    }
    // Do this before Tokio constructs its runtime (and therefore before Bamboo
    // opens any application sockets/files). The adjustment is best-effort and
    // reports failures directly to stderr because logging is not initialized yet.
    nofile_limit::raise_nofile_limit_best_effort();
    // Explicitly enabled export is independent of logging. Failure is fail-open
    // and diagnostics never include the endpoint or exporter error payload.
    let mut telemetry = bamboo_infrastructure::telemetry::init_from_env().unwrap_or_else(|error| {
        eprintln!("warning: telemetry export unavailable: {error}");
        bamboo_infrastructure::telemetry::init_local_from_env().unwrap_or_default()
    });
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .thread_stack_size(thread_stack)
        .enable_all()
        .build()
        .expect("build Bamboo Tokio runtime");
    runtime.block_on(run(&mut telemetry));
    // Flush before runtime teardown: unrelated blocking tasks can delay Tokio's
    // Drop. The exporter has its own worker and a fixed shutdown budget.
    let _ = telemetry.shutdown();
    diagnostics::drain();
}

fn exit_after_telemetry(
    telemetry: &mut bamboo_infrastructure::telemetry::TelemetryGuard,
    code: i32,
) -> ! {
    // Ordinary command errors use process::exit, which does not run destructors.
    // Preserve the exit status while giving completed spans a bounded flush.
    let _ = telemetry.shutdown();
    diagnostics::drain();
    std::process::exit(code)
}

fn exit_cli_startup_error(
    telemetry: &mut bamboo_infrastructure::telemetry::TelemetryGuard,
    json_output: bool,
    error: &str,
    code: i32,
) -> ! {
    if json_output {
        bamboo_agent::headless::print_stream_startup_error(error);
    }
    eprintln!("{error}");
    exit_after_telemetry(telemetry, code);
}

async fn run(telemetry: &mut bamboo_infrastructure::telemetry::TelemetryGuard) {
    let cli = Cli::parse();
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
        Some(Commands::Acp(_))
        | Some(Commands::AcpAdapters { .. })
        | Some(Commands::SubagentWorker { .. })
        | Some(Commands::CodexProviderToken { .. })
        | Some(Commands::Actor { .. })
        | Some(Commands::Broker { .. })
        | Some(Commands::BrokerAgent { .. })
        | Some(Commands::Health { .. })
        | Some(Commands::Status { .. })
        | Some(Commands::Sessions { .. })
        | Some(Commands::Stop { .. })
        | Some(Commands::Respond { .. })
        | Some(Commands::Session { .. })
        | Some(Commands::History { .. })
        | Some(Commands::Schedules { .. })
        | Some(Commands::Skills { .. })
        | Some(Commands::Mcp { .. })
        | Some(Commands::Plugin { .. })
        | Some(Commands::Init { .. })
        | Some(Commands::Doctor { .. })
        | Some(Commands::Completions { .. })
        | Some(Commands::Tickets { .. })
        | None => {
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

    // Top-level quick run: `bamboo -p "<prompt>"` — a complete headless server.
    let command = match cli.command {
        Some(command) => command,
        None => {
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
                    exit_cli_startup_error(
                        telemetry,
                        headless_json_output,
                        "empty prompt on stdin",
                        1,
                    );
                }
                trimmed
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
            bamboo_config::paths::init_bamboo_dir(bamboo_home_dir.clone());
            // SAFETY: main thread, before any async runtime work reads the env.
            unsafe {
                std::env::set_var("BAMBOO_DATA_DIR", bamboo_home_dir.as_os_str());
            }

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
            let result = if cli.headless_json {
                bamboo_agent::headless::run_json(args).await
            } else {
                bamboo_agent::headless::run(args).await
            };
            if let Err(e) = result {
                eprintln!("run failed: {e}");
                exit_after_telemetry(telemetry, 1);
            }
            return;
        }
    };

    match command {
        Commands::AcpAdapters { command, data_dir } => {
            use bamboo_server::acp_runtime::Adapter;
            let data = data_dir.unwrap_or_else(bamboo_config::paths::bamboo_dir);
            let mut reports = Vec::new();
            for adapter in Adapter::ALL {
                let status = match &command {
                    AdapterCommand::Status => adapter.status_in(&data).await,
                    AdapterCommand::Install { adapter: chosen } => {
                        if !matches!(
                            (chosen.as_str(), adapter),
                            ("all", _) | ("claude", Adapter::Claude) | ("codex", Adapter::Codex)
                        ) {
                            continue;
                        }
                        match adapter.install(&data).await {
                            Ok(status) => status,
                            Err(error) => {
                                eprintln!("{} installation failed: {error}", adapter.package());
                                exit_after_telemetry(telemetry, 1);
                            }
                        }
                    }
                };
                reports.push(status);
            }
            println!(
                "{}",
                serde_json::to_string_pretty(&reports).expect("adapter status")
            );
        }
        Commands::Acp(args) => {
            let data_dir = args
                .data_dir
                .clone()
                .unwrap_or_else(bamboo_config::paths::resolve_bamboo_dir);
            bamboo_config::paths::init_bamboo_dir(data_dir.clone());
            // SAFETY: this is process startup, before the ACP runtime starts its tasks.
            unsafe {
                std::env::set_var("BAMBOO_DATA_DIR", data_dir.as_os_str());
            }
            if let Err(error) = bamboo_agent::headless::acp::serve(args, data_dir).await {
                eprintln!("ACP failed: {error}");
                exit_after_telemetry(telemetry, 1);
            }
        }
        Commands::Serve(args) => {
            use bamboo_agent::server::{self, StartupPassword};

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

            // Stabilize the data dir for the lifetime of this process.
            bamboo_config::paths::init_bamboo_dir(bamboo_home_dir.clone());
            // Keep runtime path resolution consistent: most helpers derive their base dir from
            // BAMBOO_DATA_DIR / `${HOME}/.bamboo` via `core::paths::bamboo_dir()`.
            // SAFETY: Called on the main thread before any async runtime work begins,
            // so no concurrent reads of the env are possible.
            unsafe {
                std::env::set_var("BAMBOO_DATA_DIR", bamboo_home_dir.as_os_str());
            }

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
            server::notify_sinks::set_sidecar_mode(parent_pid.is_some());

            // Start server using the unified config
            if supervisor_scope_native_confirmation {
                eprintln!("Starting Bamboo server at {}", config.server_addr());
            } else {
                println!("Starting Bamboo server at {}", config.server_addr());
            }

            let port = config.server.port;
            let static_dir = config.server.static_dir.take();
            let tls = config.server.tls.take();
            let bind = config.server.bind.as_str();
            let shutdown_directory = parent_pid.and_then(|_| {
                std::env::var_os(server::MANAGED_SHUTDOWN_DIR_ENV).map(PathBuf::from)
            });
            let result = if let Some(directory) = shutdown_directory {
                server::run_with_managed_shutdown(
                    bamboo_home_dir,
                    port,
                    bind,
                    static_dir,
                    tls,
                    supervisor_scope_native_confirmation,
                    directory,
                )
                .await
            } else if supervisor_scope_native_confirmation {
                server::run_with_native_scope_confirmation(
                    bamboo_home_dir,
                    port,
                    bind,
                    static_dir,
                    tls,
                )
                .await
            } else if parent_pid.is_none() {
                let startup_password = match password {
                    Some(password) => StartupPassword::Set(password),
                    None => StartupPassword::Initialize {
                        required: require_password
                            || password_file.is_some()
                            || ((is_background_child || access_password::is_interactive())
                                && !bamboo_server::config::is_loopback_bind(bind)),
                        read_initial_password: Box::new(move || {
                            access_password::read_initial_password(password_file.as_deref())
                        }),
                    },
                };
                server::run_with_startup_access_password(
                    bamboo_home_dir,
                    port,
                    bind,
                    static_dir,
                    tls,
                    startup_password,
                    background_ready_file.map(background_serve::notify_listening),
                )
                .await
            } else {
                server::run_with_bind_and_static_tls(bamboo_home_dir, port, bind, static_dir, tls)
                    .await
            };

            if let Err(e) = result {
                eprintln!("Failed to start server: {}", e);
                exit_after_telemetry(telemetry, 1);
            }
        }

        Commands::Tui {
            server_url,
            session_id,
            model,
            theme,
            keymap,
            auto_serve,
            no_auto_serve,
        } => {
            let auto_serve = if auto_serve {
                bamboo_tui::AutoServeMode::Auto
            } else if no_auto_serve {
                bamboo_tui::AutoServeMode::Off
            } else {
                bamboo_tui::AutoServeMode::Prompt
            };
            // `bamboo_tui::run` fails closed on a non-TTY stdin/stdout before
            // touching terminal state (raw mode / alternate screen), so a
            // scripted `bamboo tui` errors cleanly instead of garbling output.
            let result = bamboo_tui::run(bamboo_tui::TuiOptions {
                server_url,
                session_id,
                model,
                auto_serve,
                theme,
                keymap,
            })
            .await;
            if let Err(e) = result {
                eprintln!("{e}");
                exit_after_telemetry(telemetry, 1);
            }
        }

        Commands::Completions { shell } => {
            use clap::CommandFactory;
            let mut cmd = Cli::command();
            let name = cmd.get_name().to_string();
            clap_complete::generate(shell, &mut cmd, name, &mut std::io::stdout());
        }

        Commands::SubagentWorker { print_capabilities } => {
            if print_capabilities {
                let report = bamboo_subagent::WorkerCapabilityReport::current();
                println!(
                    "{}",
                    serde_json::to_string(&report)
                        .expect("worker capability report must serialize")
                );
                return;
            }
            let result = bamboo_agent::subagent_worker::run().await;
            if let Err(e) = &result {
                eprintln!("subagent-worker failed: {e}");
            }
            if let SubagentWorkerProcessAction::HardExit(code) =
                subagent_worker_process_action(&result)
            {
                std::process::exit(code);
            }
        }

        Commands::CodexProviderToken { path } => {
            match bamboo_agent::acp_worker::codex::read_codex_provider_token(&path) {
                Ok(token) => println!("{token}"),
                Err(error) => {
                    eprintln!("{error}");
                    exit_after_telemetry(telemetry, 1);
                }
            }
        }

        Commands::Tickets { command } => {
            if let Err(error) = bamboo_agent::ticket_cli::run(command).await {
                eprintln!("{error:#}");
                exit_after_telemetry(telemetry, 1);
            }
        }
        Commands::Actor { command } => {
            let result = match command {
                ActorCommands::Run {
                    prompt,
                    model,
                    role,
                    workspace,
                    data_dir,
                    echo,
                    raw,
                } => {
                    bamboo_agent::actor_cli::run(bamboo_agent::actor_cli::ActorRunArgs {
                        prompt,
                        model,
                        role,
                        workspace,
                        data_dir,
                        echo,
                        raw,
                    })
                    .await
                }
                ActorCommands::Serve {
                    role,
                    id,
                    model,
                    workspace,
                    data_dir,
                    echo,
                    bind,
                    tls,
                    cert_file,
                    key_file,
                    token,
                } => {
                    bamboo_agent::actor_cli::serve(bamboo_agent::actor_cli::ActorServeArgs {
                        role,
                        id,
                        model,
                        workspace,
                        data_dir,
                        echo,
                        bind,
                        tls,
                        cert_file,
                        key_file,
                        token,
                    })
                    .await
                }
                ActorCommands::List => bamboo_agent::actor_cli::list().await,
                ActorCommands::Call { agent, prompt, raw } => {
                    bamboo_agent::actor_cli::call(bamboo_agent::actor_cli::ActorCallArgs {
                        agent,
                        prompt,
                        raw,
                    })
                    .await
                }
            };
            if let Err(e) = result {
                eprintln!("actor command failed: {e}");
                exit_after_telemetry(telemetry, 1);
            }
        }

        Commands::Broker { command } => {
            let BrokerCommands::Serve {
                bind,
                token,
                root,
                peer_policy_stdin,
                cert,
                key,
                max_connections,
                messages_per_second,
                message_burst,
                max_pending_per_mailbox,
            } = command;
            let peer_policy = if peer_policy_stdin {
                use std::io::Read;
                let mut bytes = Vec::new();
                let parsed = std::io::stdin()
                    .lock()
                    .take(bamboo_broker::MAX_PEER_POLICY_BYTES as u64 + 1)
                    .read_to_end(&mut bytes)
                    .ok()
                    .and_then(|_| bamboo_broker::PeerPolicy::from_json(&bytes).ok());
                let Some(policy) = parsed else {
                    eprintln!("broker: invalid scoped peer policy");
                    exit_after_telemetry(telemetry, 2);
                };
                let Ok(address) = bind.parse::<std::net::SocketAddr>() else {
                    eprintln!("broker: scoped mode requires a numeric bind address");
                    exit_after_telemetry(telemetry, 2);
                };
                if !address.ip().is_loopback() && cert.is_none() {
                    eprintln!("broker: scoped non-loopback listener requires TLS");
                    exit_after_telemetry(telemetry, 2);
                }
                Some(policy)
            } else {
                None
            };
            let token = if peer_policy.is_some() {
                String::new()
            } else {
                match token
                    .or_else(|| std::env::var("BAMBOO_BROKER_TOKEN").ok())
                    .filter(|t| !t.is_empty())
                {
                    Some(t) => t,
                    None => {
                        eprintln!(
                        "broker: a Bearer token is required (pass --token or set BAMBOO_BROKER_TOKEN)"
                    );
                        exit_after_telemetry(telemetry, 1);
                    }
                }
            };
            let root =
                root.unwrap_or_else(|| bamboo_config::paths::resolve_bamboo_dir().join("broker"));
            let listener = match tokio::net::TcpListener::bind(&bind).await {
                Ok(l) => l,
                Err(e) => {
                    eprintln!("broker: failed to bind {bind}: {e}");
                    exit_after_telemetry(telemetry, 1);
                }
            };
            let addr = listener
                .local_addr()
                .map(|a| a.to_string())
                .unwrap_or_else(|_| bind.clone());
            // #48: `--cert`/`--key` (clap `requires` enforces both-or-neither)
            // switch the listener to `wss://`. `is_tls` only for the log line
            // below — the boolean itself never gates anything security-relevant.
            let is_tls = cert.is_some();
            tracing::info!(
                %addr,
                root = %root.display(),
                tls = is_tls,
                max_connections,
                messages_per_second,
                message_burst,
                max_pending_per_mailbox,
                "bamboo broker serving"
            );
            let core = std::sync::Arc::new(
                (if peer_policy.is_some() {
                    bamboo_broker::BrokerCore::new_scoped(root)
                } else {
                    bamboo_broker::BrokerCore::new(root)
                })
                .with_max_pending_per_mailbox(max_pending_per_mailbox),
            );
            // Reclaim empty, unsubscribed mailbox dirs every 5 minutes.
            let _gc = core
                .clone()
                .spawn_mailbox_gc(std::time::Duration::from_secs(300));
            let limits = bamboo_broker::BrokerLimits {
                max_connections,
                // `parse_nonzero_u32` (the clap `value_parser` on both flags)
                // already rejected `0` at CLI-parse time, so these are
                // infallible here — no silent fallback needed.
                messages_per_second: std::num::NonZeroU32::new(messages_per_second)
                    .expect("clap value_parser rejects 0"),
                message_burst: std::num::NonZeroU32::new(message_burst)
                    .expect("clap value_parser rejects 0"),
            };
            let mut server = match peer_policy {
                Some(policy) => bamboo_broker::BrokerServer::with_peer_policy(core, policy, limits),
                None => bamboo_broker::BrokerServer::with_limits(core, token, limits),
            };
            // Fail-fast (#48): a bad/missing cert or key must abort startup, never
            // silently downgrade to plaintext.
            if let (Some(cert), Some(key)) = (&cert, &key) {
                server = match server.with_tls(cert, key) {
                    Ok(s) => s,
                    Err(e) => {
                        if peer_policy_stdin {
                            eprintln!("broker: invalid scoped TLS configuration");
                        } else {
                            eprintln!("broker: failed to load TLS cert/key: {e}");
                        }
                        exit_after_telemetry(telemetry, 1);
                    }
                };
            }
            let server = std::sync::Arc::new(server);
            if let Err(e) = server.serve(listener).await {
                eprintln!("broker server failed: {e}");
                exit_after_telemetry(telemetry, 1);
            }
        }

        Commands::BrokerAgent { command } => {
            let BrokerAgentCommands::Serve {
                broker,
                token,
                id,
                role,
                model,
                workspace,
                echo,
                mcp_proxy,
                spec_stdin,
                scoped_worker,
                paired_mode,
                print_capabilities,
                spec_file,
                tls_ca_cert,
            } = command;
            if print_capabilities {
                if !spec_stdin || spec_file.is_some() {
                    eprintln!(
                        "broker-agent capability probe requires --spec-stdin and forbids --spec-file"
                    );
                    exit_after_telemetry(telemetry, 2);
                }
                let report = bamboo_subagent::WorkerCapabilityReport::current();
                println!(
                    "{}",
                    serde_json::to_string(&report)
                        .expect("worker capability report must serialize")
                );
                return;
            }
            let paired_mode = paired_mode
                .as_deref()
                .and_then(bamboo_domain::PermissionMode::from_audit_str);
            let token = if paired_mode.is_some() {
                use std::io::{BufRead, Read};
                let mut line = String::new();
                if std::io::stdin()
                    .lock()
                    .take(66)
                    .read_line(&mut line)
                    .is_err()
                    || line.len() != 65
                    || !line.ends_with('\n')
                    || !line[..64].bytes().all(|b| b.is_ascii_hexdigit())
                {
                    eprintln!("paired worker bootstrap failed");
                    exit_after_telemetry(telemetry, 1);
                }
                std::thread::spawn(|| {
                    let _ = std::io::stdin().read(&mut [0u8]);
                    std::process::exit(0);
                });
                Some(line.trim_end().to_string())
            } else {
                token
            };
            let token = match token
                .or_else(|| std::env::var("BAMBOO_BROKER_TOKEN").ok())
                .filter(|t| !t.is_empty())
            {
                Some(t) => t,
                None => {
                    eprintln!(
                        "broker-agent: a Bearer token is required (pass --token or set BAMBOO_BROKER_TOKEN)"
                    );
                    exit_after_telemetry(telemetry, 1);
                }
            };
            let result = bamboo_agent::broker_agent::run_with_admission(
                bamboo_agent::broker_agent::BrokerAgentArgs {
                    broker,
                    token,
                    id,
                    role,
                    model,
                    workspace,
                    echo,
                    mcp_proxy,
                    spec_stdin,
                    scoped_worker,
                    spec_file,
                    tls_ca_cert,
                },
                paired_mode,
            )
            .await;
            if let Err(e) = result {
                eprintln!("broker-agent failed: {e}");
                exit_after_telemetry(telemetry, 1);
            }
        }

        Commands::Init {
            data_dir,
            provider,
            api_key,
            model,
            base_url,
            force,
            non_interactive,
        } => {
            let res = bamboo_agent::setup_cli::run_init(bamboo_agent::setup_cli::InitArgs {
                data_dir,
                provider,
                api_key,
                model,
                base_url,
                force,
                non_interactive,
            });
            if let Err(e) = res {
                eprintln!("init failed: {e:#}");
                exit_after_telemetry(telemetry, 1);
            }
        }

        Commands::Doctor { data_dir, probe } => {
            match bamboo_agent::setup_cli::run_doctor_with_probe(data_dir, probe).await {
                Ok(true) => {}
                Ok(false) => exit_after_telemetry(telemetry, 1),
                Err(e) => {
                    eprintln!("doctor failed: {e:#}");
                    exit_after_telemetry(telemetry, 1);
                }
            }
        }

        Commands::Config {
            action,
            path,
            show_secrets,
        } => {
            if let Some(ConfigAction::Set {
                key,
                value,
                data_dir,
                dry_run,
            }) = action
            {
                if let Err(e) =
                    bamboo_agent::setup_cli::run_config_set(&key, &value, data_dir, dry_run)
                {
                    eprintln!("config set failed: {e:#}");
                    exit_after_telemetry(telemetry, 1);
                }
            } else if path {
                println!("{}", bamboo_config::paths::config_json_path().display());
            } else {
                let mut config = Config::new();
                config.normalize_tool_settings();
                let config_value = match serialize_config_for_cli(config, show_secrets) {
                    Ok(value) => value,
                    Err(e) => {
                        eprintln!("Failed to serialize config: {}", e);
                        exit_after_telemetry(telemetry, 1);
                    }
                };

                match serde_json::to_string_pretty(&config_value) {
                    Ok(json) => println!("{}", json),
                    Err(e) => {
                        eprintln!("Failed to render config as JSON: {}", e);
                        exit_after_telemetry(telemetry, 1);
                    }
                }
            }
        }

        Commands::Health { conn } => {
            if let Err(e) = bamboo_agent::admin_cli::health(conn.into()).await {
                eprintln!("{e}");
                exit_after_telemetry(telemetry, 1);
            }
        }

        Commands::Status { conn } => {
            if let Err(e) = bamboo_agent::admin_cli::status(conn.into()).await {
                eprintln!("{e}");
                exit_after_telemetry(telemetry, 1);
            }
        }

        Commands::Sessions { conn } => {
            if let Err(e) = bamboo_agent::admin_cli::sessions_list(conn.into()).await {
                eprintln!("{e}");
                exit_after_telemetry(telemetry, 1);
            }
        }

        Commands::Stop { session_id, conn } => {
            if let Err(e) = bamboo_agent::admin_cli::stop(conn.into(), &session_id).await {
                eprintln!("{e}");
                exit_after_telemetry(telemetry, 1);
            }
        }

        Commands::Respond {
            session_id,
            answer,
            pending,
            json,
            conn,
        } => {
            let result = if pending {
                bamboo_agent::admin_cli::respond_pending(conn.into(), &session_id, json).await
            } else {
                // clap enforces `answer` is present when --pending is absent.
                let answer = answer.unwrap_or_default();
                bamboo_agent::admin_cli::respond(conn.into(), &session_id, &answer).await
            };
            if let Err(e) = result {
                eprintln!("{e}");
                exit_after_telemetry(telemetry, 1);
            }
        }

        Commands::Session { command } => {
            let result = match command {
                SessionCommands::Show {
                    session_id,
                    json,
                    conn,
                } => bamboo_agent::admin_cli::session_show(conn.into(), &session_id, json).await,
                SessionCommands::Delete {
                    session_id,
                    yes,
                    conn,
                } => bamboo_agent::admin_cli::session_delete(conn.into(), &session_id, yes).await,
            };
            if let Err(e) = result {
                eprintln!("{e}");
                exit_after_telemetry(telemetry, 1);
            }
        }

        Commands::History { session_id, conn } => {
            if let Err(e) = bamboo_agent::admin_cli::history(conn.into(), &session_id).await {
                eprintln!("{e}");
                exit_after_telemetry(telemetry, 1);
            }
        }

        Commands::Schedules { command } => {
            use bamboo_agent::admin_cli;
            let result = match command {
                SchedulesCommands::List { json, conn } => {
                    admin_cli::schedules_list(conn.into(), json).await
                }
                SchedulesCommands::Show {
                    schedule_id,
                    json,
                    conn,
                } => admin_cli::schedules_show(conn.into(), &schedule_id, json).await,
                SchedulesCommands::Create {
                    name,
                    cron,
                    every,
                    daily,
                    prompt,
                    model,
                    workspace,
                    timezone,
                    disabled,
                    json,
                    conn,
                } => {
                    admin_cli::schedules_create(
                        conn.into(),
                        admin_cli::ScheduleCreateArgs {
                            name,
                            cron,
                            every,
                            daily,
                            prompt,
                            model,
                            workspace,
                            timezone,
                            disabled,
                            json,
                        },
                    )
                    .await
                }
                SchedulesCommands::Delete {
                    schedule_id,
                    yes,
                    conn,
                } => admin_cli::schedules_delete(conn.into(), &schedule_id, yes).await,
                SchedulesCommands::Run { schedule_id, conn } => {
                    admin_cli::schedules_run(conn.into(), &schedule_id).await
                }
                SchedulesCommands::Runs {
                    schedule_id,
                    json,
                    conn,
                } => admin_cli::schedules_runs(conn.into(), &schedule_id, json).await,
            };
            if let Err(e) = result {
                eprintln!("{e}");
                exit_after_telemetry(telemetry, 1);
            }
        }

        Commands::Skills { command } => {
            let SkillsCommands::List { data_dir } = command;
            if let Err(e) = bamboo_agent::read_cli::skills_list(data_dir).await {
                eprintln!("{e}");
                exit_after_telemetry(telemetry, 1);
            }
        }

        Commands::Mcp { command } => {
            let result = match command {
                // Offline read (no server) — unchanged.
                McpCommands::List { data_dir } => bamboo_agent::read_cli::mcp_list(data_dir).await,
                // Server-backed verbs over the /api/v1/mcp routes.
                McpCommands::Status { conn, json } => {
                    bamboo_agent::admin_cli::mcp_status(conn.into(), json).await
                }
                McpCommands::Connect { name, conn } => {
                    bamboo_agent::admin_cli::mcp_connect(conn.into(), &name).await
                }
                McpCommands::Disconnect { name, conn } => {
                    bamboo_agent::admin_cli::mcp_disconnect(conn.into(), &name).await
                }
                McpCommands::Refresh { name, conn } => {
                    bamboo_agent::admin_cli::mcp_refresh(conn.into(), name.as_deref()).await
                }
                McpCommands::Tools { name, conn, json } => {
                    bamboo_agent::admin_cli::mcp_tools(conn.into(), name.as_deref(), json).await
                }
                McpCommands::Add { json, conn } => {
                    bamboo_agent::admin_cli::mcp_add(conn.into(), &json).await
                }
                McpCommands::Remove { name, yes, conn } => {
                    bamboo_agent::admin_cli::mcp_remove(conn.into(), &name, yes).await
                }
            };
            if let Err(e) = result {
                eprintln!("{e}");
                exit_after_telemetry(telemetry, 1);
            }
        }

        Commands::Plugin { command } => {
            let result = match command {
                PluginCommands::Install {
                    source,
                    sha256,
                    allow_unverified,
                    allow_untrusted_host,
                    allow_unsigned,
                    insecure,
                    conn,
                } => {
                    bamboo_agent::plugin_cli::install(
                        conn.into(),
                        &source,
                        sha256.as_deref(),
                        allow_unverified,
                        allow_untrusted_host,
                        allow_unsigned,
                        insecure,
                    )
                    .await
                }
                PluginCommands::Retained { data_dir, json } => {
                    let data = data_dir.unwrap_or_else(bamboo_config::paths::resolve_bamboo_dir);
                    bamboo_agent::plugin_cli::retained(&data, json)
                }
                PluginCommands::List { conn, json } => {
                    bamboo_agent::plugin_cli::list(conn.into(), json).await
                }
                PluginCommands::Remove { id, yes, conn } => {
                    bamboo_agent::plugin_cli::remove(conn.into(), &id, yes).await
                }
                PluginCommands::Update {
                    id,
                    source,
                    sha256,
                    allow_unverified,
                    allow_untrusted_host,
                    allow_unsigned,
                    insecure,
                    conn,
                } => {
                    bamboo_agent::plugin_cli::update(
                        conn.into(),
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
            };
            if let Err(e) = result {
                eprintln!("{e}");
                exit_after_telemetry(telemetry, 1);
            }
        }
    }
}

fn serialize_config_for_cli(
    mut config: Config,
    show_secrets: bool,
) -> bamboo_agent::Result<serde_json::Value> {
    if show_secrets {
        config.refresh_provider_api_keys_encrypted()?;
        config.refresh_mcp_secrets_encrypted()?;
    }
    config.normalize_tool_settings();

    // CLI output and public Config serde retain the full compatibility view.
    // Only save_to_dir persists a root DTO that excludes sidecar domains.
    let mut value = config.to_compatibility_value()?;
    if !show_secrets {
        value = bamboo_agent::server::handlers::settings::redact_config_for_api(value, &config);
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    #[test]
    fn timeout_help_distinguishes_the_run_from_request_limits() {
        use clap::CommandFactory;

        let mut command = super::Cli::command();
        let short = command.render_help().to_string();
        let long = command.render_long_help().to_string();
        for help in [&short, &long] {
            let text = help.split_whitespace().collect::<Vec<_>>().join(" ");
            assert!(text.contains("whole run"));
            assert!(text.contains("response headers deadline"));
        }
        let defaults = bamboo_llm::retry::InitialRequestLimits::default();
        for (variable, limit) in [
            (
                "BAMBOO_LLM_RETRY_ATTEMPT_TIMEOUT_MS",
                defaults.attempt_timeout,
            ),
            ("BAMBOO_LLM_RETRY_TOTAL_BUDGET_MS", defaults.total_budget),
        ] {
            assert!(long.contains(variable));
            assert!(long.contains(&format!("{}s", limit.as_secs())));
        }
        assert!(long.contains("llm_retry"));
    }

    #[test]
    fn headless_prompt_accepts_hyphen_prefixed_task_text() {
        use clap::Parser;

        let prompt = "- First requirement\n- Second requirement";
        for flag in ["-p", "--prompt"] {
            let parsed =
                super::Cli::try_parse_from(["bamboo", flag, prompt, "--permission-mode", "auto"])
                    .unwrap();
            assert_eq!(parsed.prompt.as_deref(), Some(prompt));
            assert_eq!(parsed.permission_mode.as_deref(), Some("auto"));
        }

        let stdin = super::Cli::try_parse_from(["bamboo", "-p", "-"]).unwrap();
        assert_eq!(stdin.prompt.as_deref(), Some("-"));
        assert!(super::Cli::try_parse_from(["bamboo", "--prompt"]).is_err());
    }

    #[test]
    fn native_supervisor_confirmation_is_explicit_serve_only_opt_in() {
        use clap::Parser;
        for (argv, expected) in [
            (vec!["bamboo", "serve"], false),
            (
                vec!["bamboo", "serve", "--supervisor-scope-native-confirmation"],
                true,
            ),
        ] {
            let parsed = super::Cli::try_parse_from(argv).unwrap();
            assert!(
                matches!(parsed.command, Some(super::Commands::Serve(super::ServeArgs { supervisor_scope_native_confirmation, .. })) if supervisor_scope_native_confirmation == expected)
            );
        }
        assert!(
            super::Cli::try_parse_from(["bamboo", "--supervisor-scope-native-confirmation"])
                .is_err()
        );
    }

    use super::{
        log_level_to_seed, requested_log_level, resolve_config_data_dir, serialize_config_for_cli,
        subagent_worker_process_action, SubagentWorkerProcessAction,
    };
    use bamboo_config::{Config, OpenAIConfig, ProviderConfigs, ProxyAuth};
    use bamboo_mcp::{McpServerConfig, StdioConfig, TransportConfig};
    use serde_json::json;
    use std::collections::{BTreeMap, HashMap};

    #[test]
    fn subagent_worker_errors_require_process_level_hard_exit() {
        assert_eq!(
            subagent_worker_process_action(&Ok(())),
            SubagentWorkerProcessAction::Return
        );
        assert_eq!(
            subagent_worker_process_action(&Err("connection-loss drain timed out".to_string())),
            SubagentWorkerProcessAction::HardExit(1)
        );
    }

    #[test]
    fn requested_log_level_prefers_explicit_level_then_verbose_count() {
        assert_eq!(requested_log_level(Some("error"), 2), Some("error"));
        assert_eq!(requested_log_level(None, 0), None);
        assert_eq!(requested_log_level(None, 1), Some("debug"));
        assert_eq!(requested_log_level(None, 2), Some("trace"));
        assert_eq!(requested_log_level(None, u8::MAX), Some("trace"));
    }

    #[test]
    fn rust_log_prevents_cli_level_from_being_seeded() {
        assert_eq!(log_level_to_seed(true, Some("debug")), None);
        assert_eq!(log_level_to_seed(false, Some("debug")), Some("debug"));
        assert_eq!(log_level_to_seed(false, None), None);
    }

    /// `--config <dir>` pointing at an existing directory is used as-is (same
    /// semantics as `--data-dir`).
    #[test]
    fn resolve_config_data_dir_existing_directory() {
        let dir = tempfile::tempdir().unwrap();
        let resolved = resolve_config_data_dir(dir.path()).unwrap();
        assert_eq!(resolved, dir.path());
    }

    /// `--config <dir>/config.json` (an existing file) resolves to the file's
    /// parent directory — the data dir is what actually gates `config.json`
    /// resolution downstream.
    #[test]
    fn resolve_config_data_dir_existing_file_uses_parent() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("config.json");
        std::fs::write(&config_path, "{}").unwrap();
        let resolved = resolve_config_data_dir(&config_path).unwrap();
        assert_eq!(resolved, dir.path());
    }

    /// A not-yet-created file path (common for a fresh `bamboo init --config
    /// <path>`-style flow) still resolves via its parent — existence is not
    /// required.
    #[test]
    fn resolve_config_data_dir_nonexistent_file_uses_parent() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("nested").join("config.json");
        let resolved = resolve_config_data_dir(&config_path).unwrap();
        assert_eq!(resolved, dir.path().join("nested"));
    }

    /// A bare filename with no parent component anchors on the current dir
    /// rather than erroring.
    #[test]
    fn resolve_config_data_dir_bare_filename_anchors_on_current_dir() {
        let resolved = resolve_config_data_dir(std::path::Path::new("config.json")).unwrap();
        assert_eq!(resolved, std::path::PathBuf::from("."));
    }

    /// A not-yet-created path that does NOT look like a config file (no
    /// `.json` extension) is a data DIRECTORY and is used as-is — anchoring it
    /// on its parent would land one level too high (`--data-dir` doesn't
    /// require the directory to exist either).
    #[test]
    fn resolve_config_data_dir_nonexistent_bare_directory_used_as_is() {
        let dir = tempfile::tempdir().unwrap();
        let datadir_path = dir.path().join("brand-new-datadir");
        let resolved = resolve_config_data_dir(&datadir_path).unwrap();
        assert_eq!(resolved, datadir_path);
    }

    // fields set conditionally below
    #[allow(clippy::field_reassign_with_default)]
    fn configured_config() -> Config {
        let mut config = Config::default();
        config.proxy_auth = Some(ProxyAuth {
            username: "alice".to_string(),
            password: "secret".to_string(),
        });
        *config.providers_mut() = ProviderConfigs {
            openai: Some(OpenAIConfig {
                api_key: "sk-cli-secret".to_string(),
                api_key_from_env: false,
                api_key_encrypted: None,
                credential_ref: None,
                base_url: Some("https://api.openai.com/v1".to_string()),
                model: Some("gpt-4o".to_string()),
                fast_model: None,
                vision_model: None,
                reasoning_effort: None,
                responses_only_models: vec![],
                request_overrides: None,
                extra: BTreeMap::new(),
            }),
            ..ProviderConfigs::default()
        };
        config.tools.disabled = vec![" bash ".to_string(), "read_file".to_string()];
        config.mcp.servers.push(McpServerConfig {
            id: "stdio-server".to_string(),
            name: None,
            enabled: true,
            transport: TransportConfig::Stdio(StdioConfig {
                command: "node".to_string(),
                args: vec!["server.js".to_string()],
                cwd: None,
                env: HashMap::from([("TOKEN".to_string(), "super-secret".to_string())]),
                env_encrypted: HashMap::new(),
                env_credential_refs: HashMap::new(),
                startup_timeout_ms: 5_000,
            }),
            request_timeout_ms: 5_000,
            healthcheck_interval_ms: 1_000,
            reconnect: Default::default(),
            allowed_tools: vec![],
            denied_tools: vec![],
            task_tools: Vec::new(),
        });
        config
    }

    #[test]
    fn serialize_config_for_cli_redacts_sensitive_fields_by_default() {
        let value = serialize_config_for_cli(configured_config(), false)
            .expect("CLI config should serialize");

        assert_eq!(value["providers"]["openai"]["api_key_configured"], true);
        assert!(value["providers"]["openai"].get("api_key").is_none());
        assert!(value["providers"]["openai"]
            .as_object()
            .is_some_and(|obj| !obj.contains_key("api_key_encrypted")));
        assert!(value.get("proxy_auth_encrypted").is_none());
        assert_eq!(value["mcpServers"]["stdio-server"]["env"]["TOKEN"], true);
        assert_eq!(
            value["tools"]["disabled"],
            json!(["bash", "read_file"]),
            "CLI serialization must preserve exact references for catalog-aware resolution"
        );
    }

    #[test]
    fn serialize_config_for_cli_can_include_secrets_when_requested() {
        let value = serialize_config_for_cli(configured_config(), true)
            .expect("CLI config should serialize");

        assert!(value["providers"]["openai"]["api_key_encrypted"]
            .as_str()
            .is_some());
        assert!(value.get("proxy_auth_encrypted").is_none());
        assert!(value.get("proxy_auth").is_none());
        assert_eq!(
            value["mcpServers"]["stdio-server"]["env"]["TOKEN"],
            "super-secret"
        );
        assert_eq!(
            value["tools"]["disabled"],
            json!(["bash", "read_file"]),
            "including secrets must not change exact disabled-tool references"
        );
    }

    #[test]
    fn cli_tree_includes_tui_subcommand_with_standalone_flag_surface() {
        use clap::CommandFactory;

        let cmd = super::Cli::command();
        // Full-tree consistency check (what `--help` generation relies on).
        cmd.clone().debug_assert();

        let tui = cmd
            .find_subcommand("tui")
            .expect("`tui` must be in the subcommand tree");
        let args: Vec<&str> = tui.get_arguments().map(|a| a.get_id().as_str()).collect();
        // Same flag surface as the standalone `bamboo-tui` binary.
        for expected in [
            "server_url",
            "session_id",
            "model",
            "theme",
            "auto_serve",
            "no_auto_serve",
        ] {
            assert!(args.contains(&expected), "missing --{expected} on `tui`");
        }
    }

    #[test]
    fn tui_help_parses_and_auto_serve_flags_conflict() {
        use clap::Parser;

        // `bamboo tui --help` parses down the tree (clap reports help as an
        // "error" of kind DisplayHelp).
        let Err(help) = super::Cli::try_parse_from(["bamboo", "tui", "--help"]) else {
            panic!("--help must surface as a DisplayHelp error");
        };
        assert_eq!(help.kind(), clap::error::ErrorKind::DisplayHelp);

        // The flags parse.
        assert!(super::Cli::try_parse_from(["bamboo", "tui", "--auto-serve"]).is_ok());
        assert!(super::Cli::try_parse_from([
            "bamboo",
            "tui",
            "--server-url",
            "http://127.0.0.1:9999",
            "--session-id",
            "abc",
            "-m",
            "anthropic:claude-sonnet-4",
            "--no-auto-serve",
        ])
        .is_ok());

        // --auto-serve and --no-auto-serve are mutually exclusive.
        let Err(conflict) =
            super::Cli::try_parse_from(["bamboo", "tui", "--auto-serve", "--no-auto-serve"])
        else {
            panic!("conflicting flags must be rejected");
        };
        assert_eq!(conflict.kind(), clap::error::ErrorKind::ArgumentConflict);
    }

    #[test]
    fn cli_tree_includes_plugin_subcommand_with_install_list_remove_update() {
        use clap::CommandFactory;

        let cmd = super::Cli::command();
        let plugin = cmd
            .find_subcommand("plugin")
            .expect("`plugin` must be in the subcommand tree");
        let verbs: Vec<&str> = plugin.get_subcommands().map(|c| c.get_name()).collect();
        for expected in ["install", "list", "remove", "update", "retained"] {
            assert!(verbs.contains(&expected), "missing `plugin {expected}`");
        }
    }

    #[test]
    fn plugin_help_parses_for_top_level_and_each_verb() {
        use clap::error::ErrorKind;
        use clap::Parser;

        for args in [
            vec!["bamboo", "plugin", "--help"],
            vec!["bamboo", "plugin", "install", "--help"],
            vec!["bamboo", "plugin", "list", "--help"],
            vec!["bamboo", "plugin", "retained", "--help"],
            vec!["bamboo", "plugin", "remove", "--help"],
            vec!["bamboo", "plugin", "update", "--help"],
        ] {
            let Err(help) = super::Cli::try_parse_from(&args) else {
                panic!("{args:?} must surface as a DisplayHelp error");
            };
            assert_eq!(help.kind(), ErrorKind::DisplayHelp, "{args:?}");
        }
    }

    #[test]
    fn plugin_install_parses_source_and_optional_sha256() {
        use clap::Parser;

        assert!(super::Cli::try_parse_from(["bamboo", "plugin", "install", "./my-plugin"]).is_ok());
        assert!(super::Cli::try_parse_from([
            "bamboo",
            "plugin",
            "install",
            "https://example.com/my-plugin.tar.gz",
            "--sha256",
            "deadbeef",
        ])
        .is_ok());
        // `source` is required.
        assert!(super::Cli::try_parse_from(["bamboo", "plugin", "install"]).is_err());
    }

    #[test]
    fn plugin_install_parses_allow_unverified_flag() {
        use clap::Parser;

        let parsed = super::Cli::try_parse_from([
            "bamboo",
            "plugin",
            "install",
            "https://example.com/my-plugin.tar.gz",
            "--allow-unverified",
        ])
        .expect("--allow-unverified should parse");
        let super::Commands::Plugin {
            command:
                super::PluginCommands::Install {
                    allow_unverified,
                    sha256,
                    ..
                },
        } = parsed.command.expect("a subcommand was given")
        else {
            panic!("expected Plugin::Install");
        };
        assert!(allow_unverified);
        assert!(sha256.is_none());

        // Both flags can be given together (redundant, not rejected client-side —
        // the server treats a supplied sha256 as authoritative regardless).
        assert!(super::Cli::try_parse_from([
            "bamboo",
            "plugin",
            "install",
            "https://example.com/my-plugin.tar.gz",
            "--sha256",
            "deadbeef",
            "--allow-unverified",
        ])
        .is_ok());

        // Defaults to false when omitted.
        let parsed =
            super::Cli::try_parse_from(["bamboo", "plugin", "install", "./my-plugin"]).unwrap();
        let super::Commands::Plugin {
            command:
                super::PluginCommands::Install {
                    allow_unverified, ..
                },
        } = parsed.command.expect("a subcommand was given")
        else {
            panic!("expected Plugin::Install");
        };
        assert!(!allow_unverified);
    }

    #[test]
    fn plugin_install_parses_allow_untrusted_host_flag() {
        use clap::Parser;

        let parsed = super::Cli::try_parse_from([
            "bamboo",
            "plugin",
            "install",
            "https://example.com/my-plugin.tar.gz",
            "--allow-untrusted-host",
        ])
        .expect("--allow-untrusted-host should parse");
        let super::Commands::Plugin {
            command:
                super::PluginCommands::Install {
                    allow_untrusted_host,
                    allow_unsigned,
                    ..
                },
        } = parsed.command.expect("a subcommand was given")
        else {
            panic!("expected Plugin::Install");
        };
        assert!(allow_untrusted_host);
        assert!(!allow_unsigned);

        // Defaults to false when omitted.
        let parsed =
            super::Cli::try_parse_from(["bamboo", "plugin", "install", "./my-plugin"]).unwrap();
        let super::Commands::Plugin {
            command:
                super::PluginCommands::Install {
                    allow_untrusted_host,
                    ..
                },
        } = parsed.command.expect("a subcommand was given")
        else {
            panic!("expected Plugin::Install");
        };
        assert!(!allow_untrusted_host);
    }

    #[test]
    fn plugin_install_parses_allow_unsigned_flag() {
        use clap::Parser;

        let parsed = super::Cli::try_parse_from([
            "bamboo",
            "plugin",
            "install",
            "https://example.com/my-plugin.tar.gz",
            "--allow-unsigned",
        ])
        .expect("--allow-unsigned should parse");
        let super::Commands::Plugin {
            command:
                super::PluginCommands::Install {
                    allow_unsigned,
                    allow_untrusted_host,
                    ..
                },
        } = parsed.command.expect("a subcommand was given")
        else {
            panic!("expected Plugin::Install");
        };
        assert!(allow_unsigned);
        assert!(!allow_untrusted_host);

        // All four flags/opts can be combined.
        let parsed = super::Cli::try_parse_from([
            "bamboo",
            "plugin",
            "install",
            "https://example.com/my-plugin.tar.gz",
            "--sha256",
            "deadbeef",
            "--allow-unverified",
            "--allow-untrusted-host",
            "--allow-unsigned",
        ])
        .expect("all four trust flags together should parse");
        let super::Commands::Plugin {
            command:
                super::PluginCommands::Install {
                    sha256,
                    allow_unverified,
                    allow_untrusted_host,
                    allow_unsigned,
                    ..
                },
        } = parsed.command.expect("a subcommand was given")
        else {
            panic!("expected Plugin::Install");
        };
        assert_eq!(sha256.as_deref(), Some("deadbeef"));
        assert!(allow_unverified);
        assert!(allow_untrusted_host);
        assert!(allow_unsigned);

        // Defaults to false when omitted.
        let parsed =
            super::Cli::try_parse_from(["bamboo", "plugin", "install", "./my-plugin"]).unwrap();
        let super::Commands::Plugin {
            command: super::PluginCommands::Install { allow_unsigned, .. },
        } = parsed.command.expect("a subcommand was given")
        else {
            panic!("expected Plugin::Install");
        };
        assert!(!allow_unsigned);
    }

    #[test]
    fn plugin_install_parses_insecure_flag() {
        use clap::Parser;

        let parsed = super::Cli::try_parse_from([
            "bamboo",
            "plugin",
            "install",
            "https://example.com/my-plugin.tar.gz",
            "--insecure",
        ])
        .expect("--insecure should parse");
        let super::Commands::Plugin {
            command:
                super::PluginCommands::Install {
                    insecure,
                    allow_unverified,
                    allow_untrusted_host,
                    allow_unsigned,
                    ..
                },
        } = parsed.command.expect("a subcommand was given")
        else {
            panic!("expected Plugin::Install");
        };
        assert!(insecure);
        // `--insecure` alone does NOT flip the individual `allow_*` clap
        // fields themselves (those stay whatever was literally passed on the
        // command line) — the aggregate is applied by `detect_source` when
        // building the JSON request body, exercised in `plugin_cli`'s own
        // tests (`detect_source_insecure_...`).
        assert!(!allow_unverified);
        assert!(!allow_untrusted_host);
        assert!(!allow_unsigned);

        // `--insecure` combined with an explicit `--sha256` parses too (the
        // checksum stays honored — see `plugin_cli::detect_source`'s docs).
        let parsed = super::Cli::try_parse_from([
            "bamboo",
            "plugin",
            "install",
            "https://example.com/my-plugin.tar.gz",
            "--insecure",
            "--sha256",
            "deadbeef",
        ])
        .expect("--insecure with --sha256 should parse");
        let super::Commands::Plugin {
            command:
                super::PluginCommands::Install {
                    insecure, sha256, ..
                },
        } = parsed.command.expect("a subcommand was given")
        else {
            panic!("expected Plugin::Install");
        };
        assert!(insecure);
        assert_eq!(sha256.as_deref(), Some("deadbeef"));

        // Defaults to false when omitted.
        let parsed =
            super::Cli::try_parse_from(["bamboo", "plugin", "install", "./my-plugin"]).unwrap();
        let super::Commands::Plugin {
            command: super::PluginCommands::Install { insecure, .. },
        } = parsed.command.expect("a subcommand was given")
        else {
            panic!("expected Plugin::Install");
        };
        assert!(!insecure);
    }

    #[test]
    fn plugin_update_parses_id_and_source() {
        use clap::Parser;

        assert!(super::Cli::try_parse_from([
            "bamboo",
            "plugin",
            "update",
            "hello-plugin",
            "./my-plugin-v2",
        ])
        .is_ok());
        // Both `id` and `source` are required.
        assert!(
            super::Cli::try_parse_from(["bamboo", "plugin", "update", "hello-plugin"]).is_err()
        );
    }

    #[test]
    fn plugin_update_parses_allow_unverified_flag() {
        use clap::Parser;

        let parsed = super::Cli::try_parse_from([
            "bamboo",
            "plugin",
            "update",
            "hello-plugin",
            "https://example.com/my-plugin.tar.gz",
            "--allow-unverified",
        ])
        .expect("--allow-unverified should parse on update too");
        let super::Commands::Plugin {
            command:
                super::PluginCommands::Update {
                    allow_unverified, ..
                },
        } = parsed.command.expect("a subcommand was given")
        else {
            panic!("expected Plugin::Update");
        };
        assert!(allow_unverified);
    }

    #[test]
    fn plugin_update_parses_allow_untrusted_host_and_allow_unsigned_flags() {
        use clap::Parser;

        let parsed = super::Cli::try_parse_from([
            "bamboo",
            "plugin",
            "update",
            "hello-plugin",
            "https://example.com/my-plugin.tar.gz",
            "--allow-untrusted-host",
            "--allow-unsigned",
        ])
        .expect("--allow-untrusted-host and --allow-unsigned should parse on update too");
        let super::Commands::Plugin {
            command:
                super::PluginCommands::Update {
                    allow_untrusted_host,
                    allow_unsigned,
                    ..
                },
        } = parsed.command.expect("a subcommand was given")
        else {
            panic!("expected Plugin::Update");
        };
        assert!(allow_untrusted_host);
        assert!(allow_unsigned);

        // Default to false when omitted.
        let parsed = super::Cli::try_parse_from([
            "bamboo",
            "plugin",
            "update",
            "hello-plugin",
            "./my-plugin-v2",
        ])
        .unwrap();
        let super::Commands::Plugin {
            command:
                super::PluginCommands::Update {
                    allow_untrusted_host,
                    allow_unsigned,
                    ..
                },
        } = parsed.command.expect("a subcommand was given")
        else {
            panic!("expected Plugin::Update");
        };
        assert!(!allow_untrusted_host);
        assert!(!allow_unsigned);
    }

    #[test]
    fn plugin_update_parses_insecure_flag() {
        use clap::Parser;

        let parsed = super::Cli::try_parse_from([
            "bamboo",
            "plugin",
            "update",
            "hello-plugin",
            "https://example.com/my-plugin.tar.gz",
            "--insecure",
        ])
        .expect("--insecure should parse on update too");
        let super::Commands::Plugin {
            command: super::PluginCommands::Update { insecure, .. },
        } = parsed.command.expect("a subcommand was given")
        else {
            panic!("expected Plugin::Update");
        };
        assert!(insecure);

        // Defaults to false when omitted.
        let parsed = super::Cli::try_parse_from([
            "bamboo",
            "plugin",
            "update",
            "hello-plugin",
            "./my-plugin-v2",
        ])
        .unwrap();
        let super::Commands::Plugin {
            command: super::PluginCommands::Update { insecure, .. },
        } = parsed.command.expect("a subcommand was given")
        else {
            panic!("expected Plugin::Update");
        };
        assert!(!insecure);
    }

    #[test]
    fn plugin_remove_parses_id_and_yes_flag() {
        use clap::Parser;

        assert!(super::Cli::try_parse_from(["bamboo", "plugin", "remove", "hello-plugin"]).is_ok());
        assert!(super::Cli::try_parse_from([
            "bamboo",
            "plugin",
            "remove",
            "hello-plugin",
            "--yes",
        ])
        .is_ok());
        assert!(super::Cli::try_parse_from(["bamboo", "plugin", "remove"]).is_err());
    }

    #[test]
    fn plugin_list_parses_json_flag() {
        use clap::Parser;

        assert!(super::Cli::try_parse_from(["bamboo", "plugin", "list"]).is_ok());
        assert!(super::Cli::try_parse_from(["bamboo", "plugin", "list", "--json"]).is_ok());
    }
}
