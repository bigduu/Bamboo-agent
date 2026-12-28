//! `bamboo -p` — a COMPLETE bamboo server, headless: boots the full `AppState`
//! (root tool surface incl. SubAgent → can spawn actor children), runs the
//! prompt on a root session through the same execute path the HTTP API uses,
//! streams events to the terminal, and exits when the whole tree is finished
//! (parent + children, including suspend/resume coordination).
//!
//! `-s/--session <id>` continues an existing session's loop — the headless
//! equivalent of sending the next chat message.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use actix_web::{body, web};

#[cfg(test)]
use bamboo_agent_core::storage::Storage as _;
use bamboo_agent_core::{AgentEvent, Message, Role, Session, SessionKind, TokenUsage};
use bamboo_engine::config::RunDeadline;
use bamboo_server::app_state::AppState;
use bamboo_server::handlers::agent::execute::{handle_execute, ExecuteRequest, ExecuteResponse};
use bamboo_server::handlers::agent::plugin::HeadlessDiscovery;
use bamboo_server::handlers::agent::respond::{submit_response, RespondRequest};
use bamboo_tools::permission::PermissionMode;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub mod acp;
mod artifacts;
mod completion;
mod console;
mod execution;
mod originals;
mod prompt;
mod routing;
mod segments;
mod setup;
use artifacts::{RunArtifacts, RunStage, RunStatus};
#[cfg(test)]
use routing::resolve_model_selection;
use routing::ModelSelection;

/// Parse a `--permission-mode` value into a [`PermissionMode`].
fn parse_permission_mode(s: &str) -> Result<PermissionMode, String> {
    match s.trim().to_ascii_lowercase().replace('_', "-").as_str() {
        "default" | "ask" => Ok(PermissionMode::Default),
        "plan" => Ok(PermissionMode::Plan),
        "accept-edits" | "edits" => Ok(PermissionMode::AcceptEdits),
        "dont-ask" | "deny" => Ok(PermissionMode::DontAsk),
        "bypass" | "bypass-permissions" | "yolo" => Ok(PermissionMode::BypassPermissions),
        "auto" => Ok(PermissionMode::Auto),
        other => Err(format!(
            "unknown --permission-mode '{other}' (expected: default | plan | accept-edits | dont-ask | bypass | auto)"
        )),
    }
}

/// Pick the option string matching `needle` (case-insensitive, exact-or-contains)
/// from a pending question's options, falling back to `needle` itself. Used to map
/// a y/n answer to the exact option the respond validator expects.
fn pick_option(options: &[String], needle: &str) -> String {
    options
        .iter()
        .find(|opt| opt.eq_ignore_ascii_case(needle) || opt.to_ascii_lowercase().contains(needle))
        .cloned()
        .unwrap_or_else(|| needle.to_string())
}

/// What to do with a parked pending question in headless mode, decided BEFORE
/// touching stdin so a non-interactive run can never block on un-answerable input.
enum HeadlessPromptAction {
    /// stdin is a terminal — prompt the operator interactively.
    Prompt,
    /// stdin is NOT a terminal — resolve deterministically without reading stdin.
    /// `response` is the answer to submit (the `deny` option, fail-closed);
    /// `message` explains the auto-decision to the operator/log.
    Resolve { response: String, message: String },
    /// stdin is NOT a terminal AND the gate has no submittable fail-closed answer
    /// (no `deny`-labelled option and custom answers are disabled — e.g.
    /// `exit_plan_mode`'s `["Approve …", "Stay in plan mode"]`). Routing the
    /// literal `"deny"` fallback through `submit_response` would be guaranteed
    /// invalid and the run would exit on a `respond rejected` error. Skip that
    /// doomed round-trip and exit gracefully — still fail-closed (the gated tool
    /// never runs), just cleanly (#80). `message` explains why to the operator.
    Abort { message: String },
}

/// Decide how to handle a pending question given whether stdin is a terminal.
///
/// This is the testable seam for issue #80: a background / CI / piped `bamboo -p`
/// inherits an open, non-TTY stdin that never reaches EOF, so the old
/// unconditional `read_line` blocked forever. When `is_terminal` is false we
/// resolve the question deterministically and FAIL CLOSED — we deny the gate
/// rather than auto-approve (denying is the safe default; auto-approving would be
/// a security regression) — and never read stdin. When `is_terminal` is true we
/// fall through to the existing interactive prompt.
fn resolve_headless_permission(
    is_terminal: bool,
    pending: &bamboo_agent_core::PendingQuestion,
) -> HeadlessPromptAction {
    if is_terminal {
        return HeadlessPromptAction::Prompt;
    }
    // Fail closed: pick the question's own `deny` option (e.g. permission gates use
    // ["Approve", "Deny"]) so the respond validator's exact-match accepts it.
    let deny = pick_option(&pending.options, "deny");
    // `pick_option` falls back to the literal "deny" when no option matches. For an
    // Approve-first gate with no deny-labelled option (e.g. `exit_plan_mode`'s
    // `["Approve …", "Stay in plan mode"]`), that literal is NOT one of the options,
    // so — unless the gate accepts custom answers — submitting it is guaranteed to
    // be rejected by the respond validator. Don't route a doomed answer: abort
    // gracefully instead (still fail-closed; the gated tool never runs) (#80).
    let deny_is_submittable =
        pending.allow_custom || pending.options.iter().any(|opt| opt == &deny);
    if !deny_is_submittable {
        return HeadlessPromptAction::Abort {
            message: format!(
                "cannot auto-resolve this permission gate in headless mode \
                 (no deny option among {:?} and custom answers are disabled): \"{}\". \
                 Pass --permission-mode bypass|accept-edits|dont-ask to run non-interactively.",
                pending.options,
                pending.question.trim()
            ),
        };
    }
    HeadlessPromptAction::Resolve {
        response: deny,
        message: format!(
            "no interactive approver (stdin is not a TTY): auto-denying \"{}\". \
             Pass --permission-mode bypass|accept-edits|dont-ask to run non-interactively.",
            pending.question.trim()
        ),
    }
}

/// Prompt the operator on the terminal for a parked pending question (typically a
/// permission gate, since headless has no UI approver) and map the answer to a
/// response string the engine's respond flow understands: `y`/`yes` → `approve`,
/// `n`/`no`/empty → `deny`, a number selects a listed option, anything else is
/// sent verbatim.
///
/// When stdin is NOT a terminal (background, pipe, CI), we do NOT block on a stdin
/// read — issue #80: such stdin can stay open without ever reaching EOF, so a
/// `read_line` would hang forever. Instead we resolve the gate deterministically,
/// FAIL CLOSED (deny), and return that answer. Returns `None` on EOF when stdin
/// IS a terminal (operator closed the input).
async fn prompt_pending_response(pending: &bamboo_agent_core::PendingQuestion) -> Option<String> {
    use futures::io::{AsyncBufReadExt, BufReader};
    use std::io::IsTerminal as _;
    use std::io::Write as _;

    // Decide up front, before touching stdin, so a non-TTY run can't wedge.
    match resolve_headless_permission(std::io::stdin().is_terminal(), pending) {
        HeadlessPromptAction::Resolve { response, message } => {
            eprintln!("\n⏸  {message}");
            return Some(response);
        }
        HeadlessPromptAction::Abort { message } => {
            // No submittable fail-closed answer: report and leave the question
            // unanswered rather than routing a guaranteed-invalid one (#80).
            eprintln!("\n⏸  {message}");
            return None;
        }
        HeadlessPromptAction::Prompt => {}
    }

    eprintln!("\n⏸  {}", pending.question.trim());
    if !pending.options.is_empty() {
        let opts: Vec<String> = pending
            .options
            .iter()
            .enumerate()
            .map(|(i, o)| format!("[{}] {}", i + 1, o))
            .collect();
        eprintln!("   options: {}", opts.join("   "));
    }
    eprint!("   approve? [y/N] (y=approve · n=deny · or a choice): ");
    let _ = std::io::stderr().flush();

    let mut line = String::new();
    // A pending Tokio stdin read otherwise holds runtime shutdown open
    // indefinitely when the operator cancels at a prompt.
    match BufReader::new(blocking::Unblock::new(std::io::stdin()))
        .read_line(&mut line)
        .await
    {
        Ok(0) | Err(_) => None,
        Ok(_) => {
            let trimmed = line.trim();
            // The respond validator requires an EXACT match against the pending
            // question's options (unless `allow_custom`), so map y/n to the real
            // option string (e.g. permission gates use ["Approve", "Deny"]) rather
            // than a hardcoded literal.
            let answer = match trimmed.to_ascii_lowercase().as_str() {
                "y" | "yes" => pick_option(&pending.options, "approve"),
                "n" | "no" | "" => pick_option(&pending.options, "deny"),
                _ => trimmed
                    .parse::<usize>()
                    .ok()
                    .and_then(|n| pending.options.get(n.wrapping_sub(1)).cloned())
                    .unwrap_or_else(|| trimmed.to_string()),
            };
            Some(answer)
        }
    }
}

pub struct HeadlessArgs {
    pub prompt: String,
    /// Continue this existing root session instead of creating a new one.
    pub session: Option<String>,
    pub model: Option<String>,
    pub workspace: Option<PathBuf>,
    /// First-class Project membership for a newly-created root session.
    /// Existing sessions retain their persisted membership.
    pub project_id: Option<String>,
    pub data_dir: PathBuf,
    /// Override the permission mode for this headless run (no interactive
    /// approver exists). One of: `default`, `plan`, `accept-edits`, `dont-ask`,
    /// `bypass`. `None` keeps the configured/default posture (ask-on-high-risk),
    /// which strands tool-gated runs at the first gated tool.
    pub permission_mode: Option<String>,
    /// NDJSON streaming: one JSON object per line on stdout —
    /// `session_started`, every AgentEvent verbatim, then a final `result`
    /// envelope. Nothing else is written to stdout (logs go to stderr), so
    /// the stream is pipe-safe.
    pub stream_json: bool,
    /// Per-run reasoning effort override (`none`/`low`/`medium`/`high`/`xhigh`/`max`).
    /// `None` keeps the active provider/config default.
    pub reasoning_effort: Option<String>,
    /// Per-run skill mode (e.g. `code`, `ask`). `None` keeps the session/config
    /// default. Threads into `ExecuteRequest.skill_mode`.
    pub skill_mode: Option<String>,
    /// Per-run provider override (e.g. `anthropic`, `openai`). Combined with a
    /// bare `--model <id>` to form a `provider:model` reference, or used alone to
    /// select that provider (its configured default model). When `--model` is
    /// itself `provider:model`, that provider wins and a conflicting `--provider`
    /// errors. Threads into `ExecuteRequest.model_ref` / `.provider`.
    pub provider: Option<String>,
    /// Cancel the run if it hasn't finished within this many seconds (wall
    /// clock; counts any permission-gate round trips). `None` never times out.
    /// The local caller shares its clock with the runner prompt and uses the
    /// same cancellation path as Ctrl-C.
    pub timeout_secs: Option<u64>,
    /// Explicit authorization to preserve this workspace before the prompt.
    pub protect_workspace_originals: Option<PathBuf>,
    pub artifacts_dir: Option<PathBuf>,
    /// Operator-owned private directory, separate from public run artifacts.
    pub recovery_dir: Option<PathBuf>,
    /// Isolated directories authorized for checkpointing new outputs.
    pub recovery_roots: Vec<PathBuf>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OutputMode {
    Text,
    Json,
    StreamJson,
    Protocol,
}

impl OutputMode {
    fn from_stream_json(stream_json: bool) -> Self {
        if stream_json {
            Self::StreamJson
        } else {
            Self::Text
        }
    }

    fn is_machine(self) -> bool {
        self != Self::Text
    }
}

#[derive(Default)]
struct RunControl {
    artifact_root: Option<PathBuf>,
    events: Option<mpsc::UnboundedSender<AgentEvent>>,
    cancellation: CancellationToken,
}

struct StreamResult {
    recovery: Option<std::sync::Arc<bamboo_tools::tools::exec_command::OutputRecovery>>,
    session_id: Option<String>,
    reply: Option<String>,
    usage: Option<TokenUsage>,
    artifacts: Option<RunArtifacts>,
    artifact_session: Option<Session>,
    termination: Option<RunStatus>,
    cleanup_unconfirmed: bool,
}

impl Default for StreamResult {
    fn default() -> Self {
        Self {
            session_id: None,
            reply: None,
            usage: Some(TokenUsage::default()),
            artifacts: None,
            artifact_session: None,
            termination: None,
            cleanup_unconfirmed: false,
            recovery: None,
        }
    }
}

impl StreamResult {
    fn enter(&mut self, stage: RunStage) {
        if let Some(artifacts) = self.artifacts.as_mut() {
            artifacts.enter(stage);
        }
    }

    fn print(self, error: Option<&str>) {
        let usage = self.usage.map(|usage| {
            serde_json::json!({
                "input_tokens": usage.prompt_tokens,
                "output_tokens": usage.completion_tokens,
                "total_tokens": usage.total_tokens,
            })
        });
        println!(
            "{}",
            serde_json::json!({
                "type": "result",
                "session_id": self.session_id,
                "status": if error.is_some() { "error" } else { "finished" },
                "result": self.reply,
                "error": error,
                "usage": usage,
            })
        );
    }
}

/// Print the terminal JSON result when the CLI could not start an execution.
pub fn print_stream_startup_error(error: &str) {
    StreamResult::default().print(Some(error));
}

/// Validate `--timeout` at the CLI boundary: zero would fire (almost)
/// immediately, which is never useful and is more likely a typo than intent.
fn validate_timeout_secs(secs: Option<u64>) -> Result<(), String> {
    match secs {
        Some(0) => Err("invalid --timeout '0' (expected a positive number of seconds)".to_string()),
        _ => Ok(()),
    }
}

pub async fn run(args: HeadlessArgs) -> Result<(), String> {
    let output = OutputMode::from_stream_json(args.stream_json);
    run_with_output(args, output).await
}

/// Run a headless session and write only its terminal JSON result to stdout.
pub async fn run_json(args: HeadlessArgs) -> Result<(), String> {
    run_with_output(args, OutputMode::Json).await
}

async fn run_with_output(args: HeadlessArgs, output: OutputMode) -> Result<(), String> {
    run_with_state_and_output(args, None, output).await
}

// Keep one execution implementation; controlled tests inject an isolated Host
// through this seam instead of booting real credentials or canonical memory.
#[cfg(test)]
async fn run_with_state(args: HeadlessArgs, state: AppState) -> Result<(), String> {
    let output = OutputMode::from_stream_json(args.stream_json);
    run_with_state_and_output(args, Some(web::Data::new(state)), output).await
}

async fn run_with_state_and_output(
    args: HeadlessArgs,
    state: Option<web::Data<AppState>>,
    output: OutputMode,
) -> Result<(), String> {
    let (terminal, exit) = execute(args, state, output, &RunControl::default()).await;
    if output.is_machine() {
        terminal.print(exit.as_ref().err().map(String::as_str));
    }
    exit
}

async fn execute(
    args: HeadlessArgs,
    state: Option<web::Data<AppState>>,
    output: OutputMode,
    control: &RunControl,
) -> (StreamResult, Result<(), String>) {
    let mut terminal = StreamResult::default();
    let exit = async {
        terminal.artifacts = args
            .artifacts_dir
            .as_deref()
            .map(RunArtifacts::begin)
            .transpose()
            .map_err(|error| format!("prepare run artifacts: {error}"))?;
        validate_timeout_secs(args.timeout_secs)?;
        if control.cancellation.is_cancelled() {
            terminal.termination = Some(RunStatus::Cancelled);
            return Err("run cancelled before execution".into());
        }
        let (state, discovery) = match state {
            Some(state) => (state, None),
            None => {
                let (state, discovery) = AppState::new_for_headless(args.data_dir.clone())
                    .await
                    .map_err(|error| format!("boot app state: {error}"))?;
                (web::Data::new(state), Some(discovery))
            }
        };
        let owns_host = discovery.is_some();
        let result = Box::pin(run_session(
            args,
            state.clone(),
            discovery,
            output,
            &mut terminal,
            control,
        ))
        .await;
        if owns_host {
            state.shutdown().await;
        }
        result
    }
    .await;
    let exit = if let Some(artifacts) = terminal.artifacts.take() {
        let status = terminal.termination.unwrap_or(if exit.is_ok() {
            RunStatus::Finished
        } else {
            RunStatus::Error
        });
        let export = artifacts
            .finish(
                terminal.artifact_session.as_ref(),
                status,
                terminal.artifact_session.as_ref().and(terminal.usage),
                exit.as_ref().err().map(String::as_str),
            )
            .map_err(|error| format!("write run artifacts: {error}"));
        if let (Err(_), Err(error)) = (&exit, &export) {
            eprintln!("{error}");
        }
        exit.and(export)
    } else {
        exit
    };
    if let Some(recovery) = terminal.recovery.take() {
        let status = match terminal.termination {
            Some(RunStatus::TimedOut) => "timed_out",
            Some(RunStatus::Cancelled) => "cancelled",
            Some(RunStatus::Paused) => "paused",
            _ if exit.is_err() => "error",
            _ => "finished",
        };
        // Do not hold the ACP event loop while waiting for filesystem I/O.
        let seal = tokio::task::spawn_blocking(move || recovery.finish(status));
        match tokio::time::timeout(Duration::from_secs(2), seal).await {
            Ok(Ok(Ok(()))) => (),
            Ok(Ok(Err(error))) => eprintln!("could not finalize local recovery: {error}"),
            _ => eprintln!("local recovery finalization unconfirmed"),
        }
    }
    (terminal, exit)
}

// A stopped invocation must never acquire a fresh reservation. Dropping an
// in-flight handler also drops its armed SessionExecutionReservation, which
// cancels and rolls back startup without admitting any further work.
async fn before_stop<T>(
    stop: impl std::future::Future<Output = bool>,
    operation: impl std::future::Future<Output = T>,
) -> Result<T, bool> {
    tokio::select! {
        biased;
        timed_out = stop => Err(timed_out),
        result = operation => Ok(result),
    }
}

/// State owned by one execution tree. A resumed question replaces only
/// the event subscription. It keeps the same run, console and cancellation.
struct Execution<'a> {
    state: web::Data<AppState>,
    id: String,
    invocation: std::sync::Arc<bamboo_engine::session_activation::HeadlessRun>,
    models: ModelSelection,
    reasoning_effort: Option<bamboo_domain::reasoning::ReasoningEffort>,
    output: OutputMode,
    terminal: &'a mut StreamResult,
    control: &'a RunControl,
    events: tokio::sync::broadcast::Receiver<AgentEvent>,
    console: console::Console,
    completion: completion::Completion,
}

async fn run_session(
    args: HeadlessArgs,
    state: web::Data<AppState>,
    discovery: Option<HeadlessDiscovery>,
    output: OutputMode,
    terminal: &mut StreamResult,
    control: &RunControl,
) -> Result<(), String> {
    let session = setup::open(&state, &args, terminal).await?;
    terminal.session_id = Some(session.id.clone());
    terminal.enter(RunStage::PromptAdmission);
    // A protected prompt spends its run budget on inventory and capture too.
    // Reuse this clock for inbox delivery, execution and every resume.
    let bind_clock = || {
        let deadline = RunDeadline::new(Duration::from_secs(args.timeout_secs?));
        let binding = state
            .child_completion_coordinator
            .bind_headless_run_deadline(session.id.clone(), deadline);
        Some((deadline, binding))
    };
    let admission_clock = args
        .protect_workspace_originals
        .as_ref()
        .and_then(|_| bind_clock());
    let admission_deadline = admission_clock.as_ref().map(|(clock, _)| *clock);

    // Keep the snapshot guard alive through execution, approval resumes, and drain.
    let originals = session
        .admit_prompt(&state, &args, output, control, admission_deadline, terminal)
        .await?;

    // Subscribe to the session's event stream BEFORE starting execution.
    let sender = state.get_session_event_sender(&session.id).await;
    let events = sender.subscribe();

    // Parse the optional reasoning-effort override once (applies to the initial
    // execute and to any resume after a pending question).
    let reasoning_effort = match args.reasoning_effort.as_deref() {
        Some(raw) => Some(
            bamboo_domain::reasoning::ReasoningEffort::parse(raw).ok_or_else(|| {
                format!(
                    "invalid --reasoning-effort '{raw}' (expected: none | low | medium | high | xhigh | max)"
                )
            })?,
        ),
        None => None,
    };

    // Validate the optional skill mode at the CLI boundary rather than letting the
    // skill store silently drop a malformed value downstream.
    if let Some(mode) = args.skill_mode.as_deref() {
        let ok = !mode.is_empty() && mode.chars().all(|c| c.is_ascii_alphanumeric() || c == '-');
        if !ok {
            return Err(format!(
                "invalid --skill-mode '{mode}' (expected non-empty [A-Za-z0-9-], e.g. `code` or `ask`)"
            ));
        }
    }

    match output {
        OutputMode::StreamJson => println!(
            "{}",
            serde_json::json!({
                "type": "session_started",
                "session_id": session.id,
                "resumed": args.session.is_some(),
            })
        ),
        OutputMode::Text => eprintln!("▶ session {}", session.id),
        OutputMode::Json | OutputMode::Protocol => {}
    }
    // Only an admitted, started session can initiate the default metadata check.
    if let Some(discovery) = discovery {
        let budget = admission_deadline.map_or(Duration::from_secs(10), |d| {
            d.remaining().min(Duration::from_secs(10))
        });
        discovery.start_plugins(&state, budget).await;
    }

    // Without input protection keep the ordinary execution-admission clock.
    let (run_deadline, _deadline_binding) = admission_clock.or_else(bind_clock).unzip();
    let setup::SessionSetup {
        id: session_id,
        config: config_snapshot,
        models: model_selection,
        ..
    } = session;
    let invocation = state
        .session_activation_router
        .bind_headless_run(session_id.clone());
    if config_snapshot.context_management.strategy
        == bamboo_config::ContextManagementStrategy::StateFirst
    {
        invocation.enable_argument_recovery();
    }
    if let Some(recovery) = &terminal.recovery {
        invocation.enable_output_recovery(recovery.clone());
    }

    if let Some(snapshot) = &originals {
        if std::env::var_os("BAMBOO_SHELL_SANDBOX").as_deref()
            != Some(std::ffi::OsStr::new("project"))
        {
            invocation.set_input_copy(snapshot.input_copy.clone());
        }
    }
    let stop = async {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => false,
            _ = control.cancellation.cancelled() => false,
            _ = async {
                if let Some(deadline) = run_deadline {
                    let remaining = deadline.remaining();
                    if !remaining.is_zero() {
                        tokio::time::sleep(remaining).await;
                    }
                } else {
                    std::future::pending::<()>().await;
                }
            } => true,
        }
    };
    Execution {
        state,
        id: session_id,
        invocation,
        models: model_selection,
        reasoning_effort,
        output,
        terminal,
        control,
        events,
        console: console::Console::default(),
        completion: completion::Completion::default(),
    }
    .drive(args.skill_mode, args.timeout_secs, stop)
    .await
}

fn saved_interruption(session: &Session) -> Option<RunStatus> {
    if session.last_run_status().as_deref() == Some("cancelled") {
        Some(RunStatus::Cancelled)
    } else if session.pending_question.is_some() {
        Some(RunStatus::Paused)
    } else {
        None
    }
}

#[cfg(test)]
#[path = "headless_model_routing_tests.rs"]
mod model_routing_tests;

#[cfg(all(test, unix))]
#[path = "headless_quiet_exec_tests.rs"]
mod quiet_exec_tests;

#[derive(Default)]
struct ReasoningProgress {
    chars: usize,
    last_update: Option<Instant>,
}

impl ReasoningProgress {
    fn observe(&mut self, content: &str) {
        // The engine rate-limits empty heartbeats. Do not let them
        // suppress the first actual character count after a flush.
        if content.is_empty() {
            eprintln!("[thinking: active]");
            return;
        }
        self.chars += content.chars().count();
        let now = Instant::now();
        if self
            .last_update
            .is_none_or(|last| now.duration_since(last) >= Duration::from_secs(1))
        {
            eprintln!("[thinking: {} chars]", self.chars);
            self.last_update = Some(now);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_agent_core::PendingQuestion;

    #[test]
    fn auto_permission_mode_is_accepted_explicitly() {
        assert_eq!(parse_permission_mode("auto"), Ok(PermissionMode::Auto));
    }

    fn permission_gate() -> PendingQuestion {
        PendingQuestion {
            tool_call_id: "call-1".to_string(),
            tool_name: "Bash".to_string(),
            question: "The Bash tool needs approval to run `cargo check`".to_string(),
            options: vec!["Approve".to_string(), "Deny".to_string()],
            allow_custom: false,
            source: Default::default(),
        }
    }

    /// Issue #80: when stdin is NOT a terminal, the headless prompt must resolve
    /// the gate deterministically WITHOUT reading stdin (no hang), and FAIL CLOSED
    /// (deny) rather than auto-approve.
    #[test]
    fn non_tty_fails_closed_to_deny() {
        let pending = permission_gate();
        match resolve_headless_permission(false, &pending) {
            HeadlessPromptAction::Resolve { response, message } => {
                // Resolves to the gate's own `deny` option — never `approve`.
                assert_eq!(response, "Deny");
                assert_ne!(response, "Approve");
                // The message must point the operator at the escape hatch.
                assert!(message.contains("--permission-mode"));
                assert!(message.to_ascii_lowercase().contains("deny"));
            }
            HeadlessPromptAction::Abort { .. } => {
                panic!("a gate with a real Deny option must resolve to it, not abort");
            }
            HeadlessPromptAction::Prompt => {
                panic!("non-TTY must resolve deterministically, not prompt on stdin");
            }
        }
    }

    /// When stdin IS a terminal, keep the existing interactive prompt path.
    #[test]
    fn tty_prompts_interactively() {
        let pending = permission_gate();
        assert!(matches!(
            resolve_headless_permission(true, &pending),
            HeadlessPromptAction::Prompt
        ));
    }

    /// Fail-closed deny works even for a gate with non-standard option labels:
    /// `pick_option` matches the `deny`-containing option case-insensitively, and
    /// falls back to a literal "deny" if none is present (still not "approve").
    #[test]
    fn non_tty_deny_handles_varied_options() {
        let mut pending = permission_gate();
        pending.options = vec!["Allow it".to_string(), "Deny this".to_string()];
        match resolve_headless_permission(false, &pending) {
            HeadlessPromptAction::Resolve { response, .. } => {
                assert_eq!(response, "Deny this");
            }
            HeadlessPromptAction::Abort { .. } => {
                panic!("a gate with a deny-containing option must resolve to it, not abort")
            }
            HeadlessPromptAction::Prompt => panic!("expected deterministic resolve"),
        }
    }

    /// Issue #80 (part a): an Approve-FIRST gate with NO `deny`-labelled option
    /// (e.g. `exit_plan_mode`'s `["Approve …", "Stay in plan mode"]`) must, under a
    /// non-TTY headless run, NEVER resolve to the Approve option — it stays fail
    /// closed regardless of how the no-deny case is handled.
    #[test]
    fn non_tty_approve_first_never_auto_approves() {
        let mut pending = permission_gate();
        pending.options = vec![
            "Approve (proceed with the plan)".to_string(),
            "Stay in plan mode".to_string(),
        ];
        match resolve_headless_permission(false, &pending) {
            HeadlessPromptAction::Resolve { response, .. } => assert!(
                !response.to_ascii_lowercase().contains("approve"),
                "fail-closed must never auto-approve; got {response:?}"
            ),
            // No answer is routed at all → trivially never approves.
            HeadlessPromptAction::Abort { .. } => {}
            HeadlessPromptAction::Prompt => {
                panic!("non-TTY must resolve deterministically, not prompt on stdin")
            }
        }
    }

    /// Issue #80 (part b): the same Approve-FIRST / no-deny-label gate must not
    /// route the guaranteed-invalid literal `"deny"` through `submit_response`
    /// (which would exit on a `respond rejected` error). It resolves to a graceful
    /// `Abort` that points at the escape hatch — still fail-closed, just clean.
    #[test]
    fn non_tty_approve_first_without_deny_label_aborts_gracefully() {
        let mut pending = permission_gate();
        pending.question = "Ready to code? Here is the plan…".to_string();
        pending.options = vec![
            "Approve (proceed with the plan)".to_string(),
            "Keep planning".to_string(),
            "Stay in plan mode".to_string(),
        ];
        pending.allow_custom = false;
        match resolve_headless_permission(false, &pending) {
            HeadlessPromptAction::Abort { message } => {
                assert!(message.to_ascii_lowercase().contains("cannot auto-resolve"));
                assert!(message.contains("--permission-mode"));
            }
            HeadlessPromptAction::Resolve { response, .. } => {
                // Even without part (b) the fallback must never auto-approve, but a
                // guaranteed-invalid literal answer is exactly what (b) removes.
                assert!(
                    !response.to_ascii_lowercase().contains("approve"),
                    "must never auto-approve; got {response:?}"
                );
                panic!(
                    "approve-first gate with no deny option must Abort gracefully, \
                     not route the invalid answer {response:?} through submit_response"
                );
            }
            HeadlessPromptAction::Prompt => panic!("non-TTY must resolve deterministically"),
        }
    }

    /// A gate that accepts custom answers can still submit the literal `"deny"`
    /// even with no deny-labelled option, so it resolves (does not abort).
    #[test]
    fn non_tty_no_deny_label_but_custom_allowed_resolves() {
        let mut pending = permission_gate();
        pending.options = vec!["Approve".to_string(), "Stay in plan mode".to_string()];
        pending.allow_custom = true;
        match resolve_headless_permission(false, &pending) {
            HeadlessPromptAction::Resolve { response, .. } => {
                assert_eq!(response, "deny");
            }
            HeadlessPromptAction::Abort { .. } => {
                panic!("custom-answer gates can submit the literal deny; must not abort")
            }
            HeadlessPromptAction::Prompt => panic!("non-TTY must resolve deterministically"),
        }
    }

    fn some(s: &str) -> Option<String> {
        Some(s.to_string())
    }

    fn model_ref(p: &str, m: &str) -> Option<bamboo_domain::ProviderModelRef> {
        Some(bamboo_domain::ProviderModelRef::new(p, m))
    }

    /// `-m provider:model` resolves to that exact ref, provider inferred from it.
    /// Both the ref (new cascade) and the bare model (legacy cascade) are set.
    #[test]
    fn model_selection_colon_form() {
        let sel = resolve_model_selection(&some("openai:gpt-4o"), &None, "anthropic").unwrap();
        assert_eq!(sel.model_ref, model_ref("openai", "gpt-4o"));
        assert_eq!(sel.model, some("gpt-4o"));
        assert_eq!(sel.provider, None);
    }

    /// A bare `-m <model>` binds to the configured DEFAULT provider (mirrors
    /// `actor run`) so it reliably wins over the provider default.
    #[test]
    fn model_selection_bare_model_uses_default_provider() {
        let sel = resolve_model_selection(&some("gpt-4o"), &None, "openai").unwrap();
        assert_eq!(sel.model_ref, model_ref("openai", "gpt-4o"));
        assert_eq!(sel.model, some("gpt-4o"));
        assert_eq!(sel.provider, None);
    }

    /// `--provider P` + a bare `-m <model>` compose into `ref(P, model)`.
    #[test]
    fn model_selection_provider_flag_plus_bare_model() {
        let sel = resolve_model_selection(&some("gpt-4o"), &some("openai"), "anthropic").unwrap();
        assert_eq!(sel.model_ref, model_ref("openai", "gpt-4o"));
    }

    /// `--provider P` alone passes the provider through (no ref); the handler
    /// picks that provider's default model.
    #[test]
    fn model_selection_provider_only() {
        let sel = resolve_model_selection(&None, &some("gemini"), "anthropic").unwrap();
        assert_eq!(sel.model_ref, None);
        assert_eq!(sel.provider, some("gemini"));
    }

    /// Nothing specified → all defaults flow from the session/config downstream.
    #[test]
    fn model_selection_empty_is_default() {
        let sel = resolve_model_selection(&None, &None, "anthropic").unwrap();
        assert_eq!(sel, ModelSelection::default());
    }

    /// `-m provider:model` colliding with a different `--provider` is rejected.
    #[test]
    fn model_selection_conflicting_providers_error() {
        let err = resolve_model_selection(&some("openai:gpt-4o"), &some("anthropic"), "anthropic")
            .unwrap_err();
        assert!(err.contains("conflicting providers"), "got: {err}");
    }

    /// A matching (case-insensitive) `--provider` alongside `provider:model` is fine.
    #[test]
    fn model_selection_matching_provider_ok() {
        let sel = resolve_model_selection(&some("OpenAI:gpt-4o"), &some("openai"), "x").unwrap();
        assert_eq!(sel.model_ref, model_ref("OpenAI", "gpt-4o"));
    }

    /// Malformed colon specs are rejected with a clear message.
    #[test]
    fn model_selection_malformed_colon_error() {
        assert!(resolve_model_selection(&some("openai:"), &None, "x").is_err());
        assert!(resolve_model_selection(&some(":gpt-4o"), &None, "x").is_err());
    }

    /// A bare model with neither `--provider` nor a configured default errors
    /// actionably rather than silently constructing an empty-provider ref.
    #[test]
    fn model_selection_bare_model_no_default_errors() {
        let err = resolve_model_selection(&some("gpt-4o"), &None, "   ").unwrap_err();
        assert!(err.contains("no provider"), "got: {err}");
    }

    /// `--timeout` omitted never times out.
    #[test]
    fn timeout_absent_is_valid() {
        assert!(validate_timeout_secs(None).is_ok());
    }

    /// Any positive number of seconds is accepted.
    #[test]
    fn timeout_positive_is_valid() {
        assert!(validate_timeout_secs(Some(1)).is_ok());
        assert!(validate_timeout_secs(Some(3600)).is_ok());
    }

    /// `--timeout 0` is rejected — it would fire immediately, which is never
    /// the intent and more likely a typo.
    #[test]
    fn timeout_zero_is_rejected() {
        let err = validate_timeout_secs(Some(0)).unwrap_err();
        assert!(err.contains("--timeout"), "got: {err}");
    }
}
