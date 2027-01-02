//! `bamboo -p` — a COMPLETE bamboo server, headless: boots the full `AppState`
//! (root tool surface incl. SubAgent → can spawn actor children), runs the
//! prompt on a root session through the same execute path the HTTP API uses,
//! streams events to the terminal, and exits when the whole tree is finished
//! (parent + children, including suspend/resume coordination).
//!
//! `-s/--session <id>` continues an existing session's loop — the headless
//! equivalent of sending the next chat message.

use bamboo_domain::ResultContext;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use actix_web::{body, web};

use crate::cli_approval::{Approval, UNAVAILABLE};
use bamboo_agent_core::storage::Storage as _;
use bamboo_agent_core::{AgentEvent, Message, Role, Session, SessionKind, TokenUsage};
use bamboo_engine::config::RunDeadline;
use bamboo_engine::session_app::child_session::{review_delivery, ReviewDelivery};
use bamboo_server::app_state::AppState;
use bamboo_server::handlers::agent::execute::{handle_execute, ExecuteRequest, ExecuteResponse};
use bamboo_server::handlers::agent::plugin::HeadlessDiscovery;
use bamboo_server::handlers::agent::respond::{
    get_pending_question, submit_permission_decision, submit_response, RespondRequest,
};
use bamboo_tools::permission::PermissionMode;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub mod acp;
mod artifacts;
mod deadline;
pub use deadline::CommandDeadline;
mod submission;
pub use submission::run_with_request_id;
mod originals;
use artifacts::{RunArtifacts, RunStage, RunStatus};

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
                 See bamboo --help for --permission-mode options.",
                pending.options,
                pending.question.trim()
            ),
        };
    }
    HeadlessPromptAction::Resolve {
        response: deny,
        message: format!(
            "no interactive approver (stdin is not a TTY): auto-denying \"{}\". \
             See bamboo --help for --permission-mode options.",
            pending.question.trim()
        ),
    }
}

/// Re-read an approval through the Host's redacted pending view. The
/// question shown and the subsequent one-shot decision must identify
/// the operation that paused this session.
async fn pending_for_cli(
    data: &web::Data<AppState>,
    session_id: &str,
) -> Result<Option<(bamboo_agent_core::PendingQuestion, Option<Approval>)>, &'static str> {
    let session = data
        .storage
        .load_session(session_id)
        .await
        .map_err(|_| "Could not check the saved question.")?
        .ok_or("Saved session unavailable.")?;
    let Some(pending) = session.pending_question.as_ref() else {
        return Ok(None);
    };
    let Some(message) = saved_approval(&session) else {
        return Ok(Some((pending.clone(), None)));
    };
    let generation = bamboo_domain::permission_request_generation(message).ok_or(UNAVAILABLE)?;
    let response = get_pending_question(data.clone(), web::Path::from(session_id.to_owned()))
        .await
        .map_err(|_| UNAVAILABLE)?;
    if !response.status().is_success() {
        return Err(UNAVAILABLE);
    }
    let bytes = body::to_bytes(response.into_body())
        .await
        .map_err(|_| UNAVAILABLE)?;
    let view: serde_json::Value = serde_json::from_slice(&bytes).map_err(|_| UNAVAILABLE)?;
    let approval = Approval::pending(session_id, &view)?.ok_or(UNAVAILABLE)?;
    if approval.generation() != generation || view["tool_call_id"] != pending.tool_call_id {
        return Err("Permission request changed before review.");
    }
    let mut display = pending.clone();
    display.question = view["question"]
        .as_str()
        .filter(|text| !text.trim().is_empty())
        .ok_or(UNAVAILABLE)?
        .to_owned();
    display.options = approval.choices();
    if display.options.is_empty() {
        return Err(UNAVAILABLE);
    }
    display.allow_custom = false;
    Ok(Some((display, Some(approval))))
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
    /// Override the tool policy for this run. `None` keeps the configured policy.
    /// See `bamboo --help` for modes and how each output format handles approvals.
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
    followups: Option<std::sync::Arc<bamboo_server::app_state::dubhive_tickets::Followups>>,
    acp_parts: Vec<acp::input::Part>,
    acp_mcp: Option<tokio::sync::Mutex<acp::mcp::Turn>>,
    acp_previous_model: Option<bamboo_domain::ProviderModelRef>,
    acp_instructions: Option<std::sync::Arc<str>>,
    acp_reads: Option<std::sync::Arc<bamboo_tools::tools::read::ReadScope>>,
    artifact_root: Option<PathBuf>,
    // Isolated ACP keeps settings and session data in different private roots.
    settings_root: Option<PathBuf>,
    events: Option<mpsc::UnboundedSender<acp::permissions::Frame>>,
    ask_client: bool,
    cancellation: CancellationToken,
}

struct StreamResult {
    acp_model_bound: bool,
    acp_mcp_error: Option<agent_client_protocol::Error>,
    submission: Option<submission::Reservation>,
    recovery: Option<std::sync::Arc<bamboo_tools::tools::exec_command::OutputRecovery>>,
    session_id: Option<String>,
    run_id: Option<String>,
    reply: Option<String>,
    last_response: Option<(&'static str, usize)>,
    tools: Option<PromptTools>,
    usage: Option<TokenUsage>,
    artifacts: Option<RunArtifacts>,
    artifact_session: Option<Session>,
    termination: Option<RunStatus>,
    cleanup_unconfirmed: bool,
    stdout_failed: bool,
}

impl Default for StreamResult {
    fn default() -> Self {
        Self {
            acp_model_bound: false,
            acp_mcp_error: None,
            submission: None,
            session_id: None,
            run_id: None,
            reply: None,
            last_response: None,
            tools: None,
            usage: Some(TokenUsage::default()),
            artifacts: None,
            artifact_session: None,
            termination: None,
            cleanup_unconfirmed: false,
            stdout_failed: false,
            recovery: None,
        }
    }
}

#[derive(Default, Debug, PartialEq, Eq)]
struct PromptTools {
    calls: usize,
    pending: usize,
    failed: Option<usize>,
}

/// A missing prompt boundary cannot establish ownership of any saved reply.
fn prompt_messages<'a>(session: &'a Session, prompt_id: &str) -> Option<&'a [Message]> {
    let first = session
        .messages
        .iter()
        .rposition(|m| m.role == Role::User && m.id == prompt_id)?;
    let rest = &session.messages[first + 1..];
    // An activation can append another request before the CLI reloads
    // the transcript. Runtime continuations still belong to this turn.
    let end = rest
        .iter()
        .position(bamboo_domain::is_new_user_request)
        .unwrap_or(rest.len());
    Some(&rest[..end])
}

/// Older Hosts may have persisted only the waiting status, without a
/// typed generation. Match the latest result for the parked question,
/// just as the Host does for pending interactions. This is evidence to
/// pause only. It never authorizes a decision or replays a tool.
fn saved_approval(session: &Session) -> Option<&Message> {
    let pending = session.pending_question.as_ref()?;
    let message = session.messages.iter().rev().find(|message| {
        message.role == Role::Tool
            && message.tool_call_id.as_deref() == Some(pending.tool_call_id.as_str())
    })?;
    if bamboo_domain::permission_request_generation(message).is_some() {
        return Some(message);
    }
    let payload = serde_json::from_str::<serde_json::Value>(&message.content).ok()?;
    (payload["status"] == "awaiting_permission_approval").then_some(message)
}

/// Match calls to results after the exact prompt, even if the session was
/// resumed. Prose about a future action is not evidence of a tool call.
fn prompt_tools(session: &Session, prompt_id: &str) -> Option<PromptTools> {
    let messages = prompt_messages(session, prompt_id)?;
    let approval = saved_approval(session);
    let mut calls = 0;
    let mut failed = Some(0);
    let mut pending = std::collections::HashSet::new();
    for message in messages {
        match message.role {
            Role::Assistant => {
                for call in message.tool_calls.iter().flatten() {
                    // Providers can reuse a settled ID in a later round.
                    if pending.insert(call.id.as_str()) {
                        calls += 1;
                    }
                }
            }
            Role::Tool => {
                // A parked approval has a placeholder tool response, but
                // execution is still pending for that exact occurrence.
                if approval.is_some_and(|a| std::ptr::eq(a, message)) {
                    continue;
                }
                if message
                    .tool_call_id
                    .as_deref()
                    .is_some_and(|id| pending.remove(id))
                {
                    failed = failed
                        .zip(message.tool_success)
                        .map(|(n, ok)| n + usize::from(!ok));
                }
            }
            _ => {}
        }
    }
    Some(PromptTools {
        calls,
        pending: pending.len(),
        failed,
    })
}

const SAVED_PAUSE: &str = "run paused for input or approval in the saved session";
const STDOUT_FAILURE: &str = "stdout delivery failed";

fn write_stdout(args: std::fmt::Arguments<'_>) -> std::io::Result<()> {
    use std::io::Write;

    let mut stdout = std::io::stdout().lock();
    stdout.write_fmt(args)?;
    stdout.flush()
}

impl StreamResult {
    fn enter(&mut self, stage: RunStage) {
        if let Some(artifacts) = self.artifacts.as_mut() {
            artifacts.enter(stage);
        }
    }

    // A new -p prompt cannot answer an earlier approval. Check both
    // the initial lookup and the snapshot used for prompt admission.
    fn check_saved_approval(
        &mut self,
        session: &Session,
        output: OutputMode,
    ) -> Result<(), String> {
        if output != OutputMode::Protocol && saved_approval(session).is_some() {
            self.bind_session(&session.id);
            self.termination = Some(RunStatus::Paused);
            return Err(SAVED_PAUSE.into());
        }
        Ok(())
    }

    fn bind_session(&mut self, id: &str) {
        self.session_id = Some(id.to_owned());
        self.enter(RunStage::PromptAdmission);
        if let Some(artifacts) = self.artifacts.as_mut() {
            artifacts.bind_session(id);
        }
    }

    fn print(self, error: Option<&str>) -> std::io::Result<()> {
        deadline::report(|| write_stdout(format_args!("{}\n", self.frame(error))))
    }

    fn frame(&self, error: Option<&str>) -> serde_json::Value {
        let reason = self
            .last_response
            .map(|(reason, _)| reason)
            .filter(|reason| *reason != "unavailable");
        let usage = self.usage.map(|usage| {
            serde_json::json!({
                "input_tokens": usage.prompt_tokens,
                "output_tokens": usage.completion_tokens,
                "total_tokens": usage.total_tokens,
            })
        });
        serde_json::json!({
            "type": "result",
            "session_id": self.session_id,
            "run_id": self.run_id,
            "termination": self.termination.unwrap_or(RunStatus::Error),
            "status": if error.is_some() { "error" } else { "finished" },
            "result": self.reply,
            "finish_reason": reason,
            "truncated": reason.map(bamboo_llm::provider::is_output_token_limit),
            "final_round_tool_call_count": self.last_response.map(|(_, count)| count),
            "tool_call_count": self.tools.as_ref().map(|tools| tools.calls),
            "pending_tool_calls": self.tools.as_ref().map(|tools| tools.pending),
            "failed_tool_calls": self.tools.as_ref().and_then(|tools| tools.failed),
            "error": error,
            "usage": usage,
        })
    }
}

/// Print the terminal JSON result when the CLI could not start an execution.
pub fn print_stream_startup_error(error: &str) {
    if StreamResult::default().print(Some(error)).is_err() {
        eprintln!("{STDOUT_FAILURE}");
    }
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
    // The run report is final. A delivery error must not rewrite its outcome
    // or attempt another frame on a failed stream.
    if terminal.stdout_failed
        || (output.is_machine()
            && terminal
                .print(exit.as_ref().err().map(String::as_str))
                .is_err())
    {
        return Err(STDOUT_FAILURE.into());
    }
    exit
}

async fn execute(
    args: HeadlessArgs,
    state: Option<web::Data<AppState>>,
    output: OutputMode,
    control: &RunControl,
) -> (StreamResult, Result<(), String>) {
    execute_with_terminal(args, state, output, control, StreamResult::default()).await
}

async fn execute_with_terminal(
    args: HeadlessArgs,
    state: Option<web::Data<AppState>>,
    output: OutputMode,
    control: &RunControl,
    mut terminal: StreamResult,
) -> (StreamResult, Result<(), String>) {
    let exit = async {
        terminal.artifacts = args
            .artifacts_dir
            .as_deref()
            .map(RunArtifacts::begin)
            .transpose()
            .error_context("prepare run artifacts")?;
        validate_timeout_secs(args.timeout_secs)?;
        if control.cancellation.is_cancelled() {
            terminal.termination = Some(RunStatus::Cancelled);
            return Err("run cancelled before execution".into());
        }
        let boot_started = Instant::now();
        let owns_host = state.is_none();
        let builtin_team = owns_host
            && args.session.is_none()
            && args.project_id.is_none()
            && args.skill_mode.is_none()
            && args.protect_workspace_originals.is_none()
            && bamboo_engine::session_app::child_session::builtin_read_team(&args.prompt);
        // Initialize the bundled tokenizer concurrently with storage, skills
        // and local service setup. The ordinary first count shares its OnceLock.
        let _preload = builtin_team.then(|| {
            tokio::task::spawn_blocking(
                bamboo_engine::session_app::child_session::prepare_read_team,
            )
        });
        let (state, discovery) = match state {
            Some(state) => (state, None),
            None => {
                let (state, discovery) = AppState::new_for_headless(args.data_dir.clone())
                    .await
                    .error_context("boot app state")?;
                (web::Data::new(state), Some(discovery))
            }
        };
        if owns_host {
            tracing::debug!(target: "bamboo.team_timing", phase = "host_boot",
                elapsed_us = boot_started.elapsed().as_micros() as u64, "Headless host ready");
        }
        let result = Box::pin(run_session(
            args,
            state.clone(),
            discovery,
            builtin_team,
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
    // Freeze the run outcome before exporting. A later output error
    // changes the process status but cannot change how the run ended.
    let status = terminal.termination.unwrap_or(if exit.is_ok() {
        RunStatus::Finished
    } else {
        RunStatus::Error
    });
    if matches!(output, OutputMode::Json | OutputMode::StreamJson) {
        terminal.termination = Some(status);
    }
    let exit = if let Some(artifacts) = terminal.artifacts.take() {
        let export = artifacts
            .finish(
                terminal.artifact_session.as_ref(),
                status,
                terminal.artifact_session.as_ref().and(terminal.usage),
                exit.as_ref().err().map(String::as_str),
            )
            .error_context("write run artifacts");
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

// Production exposes the same SessionStoreV2 as both the typed store
// and the Storage trait object. Its full commit already maintains the
// index. Keep the mirror write for hosts with genuinely distinct stores.
fn separate_session_index(state: &AppState) -> bool {
    !std::ptr::addr_eq(state.storage.as_ref(), state.session_store.as_ref())
}

async fn save_prompt_session(state: &AppState, session: &Session) -> Result<(), String> {
    state
        .storage
        .save_session(session)
        .await
        .error_context("save session")?;
    if separate_session_index(state) {
        let _ = state.session_store.save_session(session).await;
    }
    Ok(())
}

async fn run_session(
    args: HeadlessArgs,
    state: web::Data<AppState>,
    discovery: Option<HeadlessDiscovery>,
    builtin_team: bool,
    output: OutputMode,
    terminal: &mut StreamResult,
    control: &RunControl,
) -> Result<(), String> {
    deadline::check_startup(terminal)?;
    let setup_started = Instant::now();
    // Admit explicit CLI intent before creating/changing a session. A selected
    // provider without a default model is an error, not parent inheritance.
    terminal.enter(RunStage::ModelResolution);
    let config_snapshot = state.config.read().await.clone();
    let model_selection = resolve_model_selection(
        &args.model,
        &args.provider,
        config_snapshot.effective_default_provider(),
    )?;
    let mut session_model_ref =
        resolve_headless_target(&config_snapshot, &state.provider_registry, &model_selection)?;
    terminal.enter(RunStage::SessionSetup);
    let requested_project = match args.project_id.as_deref() {
        Some(raw) => {
            let value = raw.trim();
            Some(
                value
                    .parse::<bamboo_domain::ProjectId>()
                    .map_err(|_| format!("invalid --project-id '{raw}'"))?,
            )
        }
        None => None,
    };
    if let Some(project_id) = requested_project.as_ref() {
        let project = state
            .project_store
            .get(project_id)
            .error_context("validate --project-id")?;
        if project.status != bamboo_domain::ProjectStatus::Active {
            return Err(format!("Project '{project_id}' is archived"));
        }
    }

    // Validate the override before creating or modifying a session.
    let requested_permission_mode = args
        .permission_mode
        .as_deref()
        .map(parse_permission_mode)
        .transpose()?;

    // ---- session: continue or create ----
    let mut fresh_team = None;
    let session_id = match &args.session {
        Some(id) => {
            let existing = state
                .storage
                .load_session(id)
                .await
                .map_err(|e| format!("load session {id}: {e}"))?
                .ok_or_else(|| format!("session '{id}' not found"))?;
            if existing.kind != SessionKind::Root {
                return Err(format!("session '{id}' is not a root session"));
            }
            if let Some(project_id) = requested_project.as_ref() {
                let current =
                    bamboo_engine::project_context::ProjectContextResolver::checked_project_id(
                        &existing,
                        |raw, message| {
                            format!("session '{id}' carries an invalid Project identity '{raw}': {message}")
                        },
                    )?;
                if current.as_ref() != Some(project_id) {
                    return Err(format!(
                        "session '{id}' belongs to Project {}; --project-id cannot reassign it",
                        current
                            .as_ref()
                            .map(ToString::to_string)
                            .unwrap_or_else(|| "Unassigned".to_string())
                    ));
                }
            }
            terminal.check_saved_approval(&existing, output)?;
            if session_model_ref.is_none() {
                // A saved target remains authoritative for this resumed run,
                // even when the legacy model-ref feature is disabled. Re-admit
                // it before appending the new prompt; never borrow a new default.
                let mut inherited = existing.model_ref.clone().or_else(|| {
                    bamboo_engine::session_app::provider_model::session_effective_model_ref(
                        &existing,
                    )
                });
                if inherited.is_none() {
                    if let Some(provider) = existing.provider_name() {
                        let provider =
                            bamboo_engine::model_config_helper::resolve_provider_routing_key(
                                &config_snapshot,
                                &provider,
                                &state.provider_registry,
                            )
                            .error_context("resolve headless inherited provider")?;
                        let model =
                            bamboo_engine::model_config_helper::get_default_model_for_provider(
                                &config_snapshot,
                                &provider,
                            )
                            .error_context("resolve headless inherited model")?;
                        inherited = Some(bamboo_domain::ProviderModelRef::new(provider, model));
                    }
                }
                if let Some(mut target) = inherited {
                    if target.is_placeholder() {
                        return Err(
                            "invalid headless inherited provider/model reference".to_string()
                        );
                    }
                    target.model = target.model.trim().to_string();
                    target.provider =
                        bamboo_engine::model_config_helper::resolve_provider_routing_key(
                            &config_snapshot,
                            &target.provider,
                            &state.provider_registry,
                        )
                        .error_context("resolve headless inherited provider")?;
                    bamboo_engine::model_config_helper::try_resolve_exact_model(
                        &config_snapshot,
                        &state.provider_registry,
                        &target,
                    )
                    .error_context("admit headless inherited model")?;
                    session_model_ref = Some(target);
                }
            }
            id.clone()
        }
        None => {
            let workspace = args
                .workspace
                .clone()
                .or_else(|| std::env::current_dir().ok());
            let workspace_display = workspace
                .as_deref()
                .map(bamboo_config::paths::path_to_display_string);
            let workspace = bamboo_server::project_context::validate_workspace_assignment(
                &state.project_store,
                requested_project.as_ref(),
                workspace_display.as_deref(),
            )
            .error_context("validate headless workspace")?;
            // A fresh CLI root without a target relies on the execute handler's
            // default route. Check availability without pinning a model or
            // exposing registry details. A resumed root can have its own route.
            if output != OutputMode::Protocol
                && session_model_ref.is_none()
                && bamboo_engine::model_config_helper::resolve_provider_routing_key(
                    &config_snapshot,
                    config_snapshot.effective_default_provider(),
                    &state.provider_registry,
                )
                .is_err()
            {
                terminal.enter(RunStage::ModelResolution);
                return Err("No default provider is available. Run `bamboo init` to configure one or select a configured provider with --provider.".into());
            }
            let mut title: String = args.prompt.chars().take(48).collect();
            if title.len() < args.prompt.len() {
                title.push('…');
            }
            let mut session = Session::new(uuid::Uuid::new_v4().to_string(), String::new());
            session.title = title;
            session.title_generated = true;
            if let Some(project_id) = requested_project.as_ref() {
                session.set_project_id_meta(project_id.to_string());
            }
            // Skill selection precedes the first prompt refresh. Pin it in
            // the same validated workspace that load_skill will resolve.
            if let Some(path) = workspace.as_deref() {
                let display = bamboo_config::paths::path_to_display_string(path);
                session.set_workspace_path_meta(display.clone());
                session.workspace = Some(display);
            }
            let id = session.id.clone();
            // No live actor or external index can see this fresh CLI root yet.
            // Make its first durable snapshot include the admitted user prompt,
            // permission mode and model. Recovery still needs a saved owner.
            if builtin_team
                && args.recovery_dir.is_none()
                && terminal.artifacts.is_none()
                && !separate_session_index(&state)
            {
                fresh_team = Some(Box::new(session));
            } else {
                state
                    .storage
                    .save_session(&session)
                    .await
                    .error_context("save session")?;
                if separate_session_index(&state) {
                    state
                        .session_store
                        .save_session(&session)
                        .await
                        .error_context("index session")?;
                }
            }
            id
        }
    };
    terminal.bind_session(&session_id);
    // An Inbox delivery can outlive this CLI process. Reject invalid turn
    // options before changing permissions, pinning a model or queuing input.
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

    // A protected prompt spends its run budget on inventory and capture too.
    // Reuse this clock for inbox delivery, execution and every resume.
    let command_clock = deadline::current();
    let bind_clock = || {
        let deadline = command_clock.or_else(|| {
            args.timeout_secs
                .map(|secs| RunDeadline::new(Duration::from_secs(secs)))
        })?;
        let binding = state
            .child_completion_coordinator
            .bind_headless_run_deadline(session_id.clone(), deadline);
        Some((deadline, binding))
    };
    // Inventory, backup and any stdio handshake spend the same prompt budget.
    let admission_clock = (args.protect_workspace_originals.is_some()
        || control.acp_mcp.is_some()
        || command_clock.is_some())
    .then(bind_clock)
    .flatten();
    let admission_deadline = admission_clock.as_ref().map(|(clock, _)| *clock);
    if let Some(directory) = args.recovery_dir.clone() {
        let roots = args.recovery_roots.clone();
        let data = args.data_dir.clone();
        let settings = control.settings_root.clone();
        let artifacts = control
            .artifact_root
            .clone()
            .or_else(|| args.artifacts_dir.clone());
        let workspace = args.protect_workspace_originals.clone();
        let owner = session_id.clone();
        // Inventory the operator's roots before any tool runs, off the ACP event loop.
        let prepared = tokio::task::spawn_blocking(move || {
            let mut excluded = vec![data.as_path()];
            if let Some(root) = settings.as_deref() {
                excluded.push(root);
            }
            if let Some(root) = artifacts.as_deref() {
                excluded.push(root);
            }
            bamboo_tools::tools::exec_command::OutputRecovery::begin(
                &directory,
                &roots,
                &excluded,
                workspace.as_deref(),
                &owner,
            )
        })
        .await
        .error_context("prepare local recovery worker")?
        .error_context("prepare local recovery")?;
        terminal.recovery = Some(prepared);
    }

    // Capture before inbox admission. A resumed live actor can react to the
    // message before handle_execute returns. Keep the scratch guard through
    // the entire invocation, including resumed interactions.
    let originals;
    let prompt_id;
    // A live actor can consume the Inbox before handle_execute returns.
    // Install the trusted append before publishing its input.
    let ticket_turns = state.ticket_turns.clone();
    let _ticket_binding = control
        .followups
        .as_ref()
        .map(|rows| ticket_turns.bind(&session_id, rows.clone()))
        .transpose()?;
    let instructed_run = (control.acp_instructions.is_some()
        || control.acp_reads.is_some()
        || control.acp_mcp.is_some())
    .then(|| {
        let run = state
            .session_activation_router
            .bind_headless_run_with_instructions(
                session_id.clone(),
                control.acp_instructions.clone(),
            );
        if let Some(scope) = &control.acp_reads {
            run.bind_read_scope(scope.clone());
        }
        run
    });

    // Append the prompt as the driving user message (execute runs the session's
    // last user turn — same contract as the HTTP API).
    //
    // #74: the `no_human_approver` posture is no longer set here. It rides on the
    // `ExecuteRequest` below (`no_human_approver: true`) and is re-derived +
    // OVERWRITTEN per execute by the handler, so a session first run headlessly
    // and later reopened interactively correctly resets to the human-present
    // posture instead of staying sticky-true.
    {
        let mut session = match fresh_team {
            Some(session) => *session,
            None => state
                .storage
                .load_session(&session_id)
                .await
                .error_context("load session")?
                .ok_or_else(|| "session vanished".to_string())?,
        };
        if output == OutputMode::Protocol
            && args.session.is_some()
            && !args.workspace.as_deref().is_some_and(|root| {
                acp::workspace::matches_saved(&session, requested_project.as_ref(), root)
            })
        {
            return Err("ACP workspace or Project binding changed".into());
        }
        terminal.check_saved_approval(&session, output)?;
        if let Some(mode) = requested_permission_mode {
            state.permission_checker.set_permission_mode(mode);
            eprintln!(
                "• permission mode: {}",
                args.permission_mode.as_deref().unwrap_or_default()
            );
        }

        // Bind the resolved session before any prompt can enter the Inbox.
        if let Some(request) = &terminal.submission {
            request.bind(&args, &session, &config_snapshot, &state)?;
        }

        originals = originals::prepare(
            &args,
            &session,
            &control.cancellation,
            admission_deadline,
            terminal,
        )
        .await?;
        if let Some(snapshot) = &originals {
            eprintln!("Workspace originals: {}", snapshot.receipt());
        }
        // Starting an approved subprocess can itself modify the checkout.
        // Wait for recovery inventory and original capture before any spawn.
        if let Some(mcp) = &control.acp_mcp {
            let tools = mcp.lock().await.start(admission_deadline).await;
            if control.cancellation.is_cancelled() {
                terminal.termination = Some(RunStatus::Cancelled);
                return Err("ACP MCP startup cancelled".into());
            }
            if admission_deadline.is_some_and(|d| d.remaining().is_zero()) {
                terminal.termination = Some(RunStatus::TimedOut);
                return Err("ACP prompt timed out during MCP startup".into());
            }
            let tools = tools.map_err(|error| {
                terminal.acp_mcp_error = Some(error);
                "ACP MCP startup failed".to_owned()
            })?;
            instructed_run
                .as_ref()
                .expect("ACP prompt scope")
                .bind_prompt_tools(tools);
        }
        // ACP always queues follow-ups. Other CLI modes follow the server's
        // authority check, retaining direct saves for cold and legacy sessions.
        let protocol_resume = args.session.is_some() && matches!(output, OutputMode::Protocol);
        let via_inbox = protocol_resume
            || (args.session.is_some()
                && state
                    .session_store
                    .root_actor_input_required(&session)
                    .await
                    .error_context("classify headless prompt")?);
        let mut settings_changed = false;
        if !protocol_resume {
            if let Some(mode) = requested_permission_mode {
                let session_mode = match mode {
                    PermissionMode::Auto => bamboo_domain::SessionPermissionMode::Auto,
                    PermissionMode::BypassPermissions => {
                        bamboo_domain::SessionPermissionMode::Bypass
                    }
                    _ => bamboo_domain::SessionPermissionMode::Default,
                };
                let runtime = session
                    .agent_runtime_state
                    .get_or_insert_with(bamboo_domain::AgentRuntimeState::default);
                settings_changed = runtime.effective_permission_mode() != session_mode;
                runtime.set_permission_mode(session_mode);
            }
            // Both execute cascades rank the session's routing above a request-only pin.
            if let Some(model_ref) = &session_model_ref {
                settings_changed |= session.model_ref.as_ref() != Some(model_ref)
                    || session.model != model_ref.model
                    || session.provider_name().as_deref() != Some(model_ref.provider.as_str());
                bamboo_engine::session_app::provider_model::persist_model_ref(
                    &mut session,
                    model_ref,
                );
            }
        }
        if protocol_resume {
            if let (Some(previous), Some(selected)) =
                (&control.acp_previous_model, &session_model_ref)
            {
                acp::models::apply_selection(&state, &mut session, previous, selected).await?;
                terminal.acp_model_bound = true;
            }
        }
        let parts = acp::input::store_parts(&state, &session, &control.acp_parts).await?;
        let prompt = if via_inbox {
            let mut envelope =
                bamboo_domain::SessionMessageEnvelope::user_input(&session_id, &args.prompt);
            if let bamboo_domain::SessionMessageBody::Content(content) = &mut envelope.body {
                content.parts = parts;
            }
            let prompt = envelope
                .to_provider_message()
                .error_context("prepare headless prompt")?;
            // Persist changed settings against the original transcript only.
            // The Actor must checkpoint the queued prompt with its Inbox cursor.
            if settings_changed {
                save_prompt_session(&state, &session).await?;
            }
            let expected = bamboo_domain::RootChatModePrecondition {
                birth_token: session.root_mode_birth_token(),
                epoch: session.root_mode_transition_epoch,
                tool_authority_revision: session.root_tool_authority_revision,
                root_orchestration_prompt: None,
            };
            state
                .session_messenger
                .admit_with_root_chat_mode(
                    envelope,
                    bamboo_domain::SessionActivationPolicy::RespectSpecificWait,
                    &expected,
                )
                .await
                .error_context("admit headless prompt")?;
            prompt
        } else if parts.is_empty() {
            Message::user(args.prompt.clone())
        } else {
            Message::user_with_parts(args.prompt.clone(), parts)
        };
        let message_id = prompt.id.clone();
        prompt_id = message_id.clone();
        session.add_message(prompt);
        if !via_inbox {
            save_prompt_session(&state, &session).await?;
            terminal.acp_model_bound = output == OutputMode::Protocol;
        }
        if let Some(artifacts) = terminal.artifacts.as_mut() {
            let permission_mode = state
                .permission_checker
                .permission_config()
                .map(|checker| checker.mode());
            artifacts
                .admit_prompt(
                    &session,
                    message_id,
                    &args,
                    &config_snapshot,
                    permission_mode,
                    originals.as_ref(),
                )
                .error_context("checkpoint run prompt")?;
        }
    }

    // Subscribe to the session's event stream BEFORE starting execution.
    let sender = state.get_session_event_sender(&session_id).await;
    let mut events = sender.subscribe();

    match output {
        OutputMode::StreamJson => {
            let started = serde_json::json!({
                "type": "session_started",
                "session_id": session_id,
                "resumed": args.session.is_some(),
            });
            if write_stdout(format_args!("{started}\n")).is_err() {
                terminal.stdout_failed = true;
                return Err(STDOUT_FAILURE.into());
            }
        }
        OutputMode::Text => eprintln!("▶ session {session_id}"),
        OutputMode::Json | OutputMode::Protocol => {}
    }
    deadline::check_startup(terminal)?;
    // Only an admitted, started session can initiate the default metadata check.
    if let Some(discovery) = discovery {
        let budget = admission_deadline.map_or(Duration::from_secs(10), |d| {
            d.remaining().min(Duration::from_secs(10))
        });
        discovery.start_plugins(&state, budget).await;
    }

    // Without input protection keep the ordinary execution-admission clock.
    deadline::dispatch();
    let (run_deadline, _deadline_binding) = admission_clock.or_else(bind_clock).unzip();
    let invocation = instructed_run.unwrap_or_else(|| {
        state
            .session_activation_router
            .bind_headless_run(session_id.clone())
    });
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
    tokio::pin!(stop);
    let mut stopping_since = None;
    let mut timed_out = false;
    let mut cancelled = false;
    let data = state;
    // -p / ExecuteRequest parity (#246 part A): every field `ExecuteRequest`
    // actually carries (model/provider/model_ref, skill_mode, reasoning_effort)
    // is threaded through from CLI flags above and below — none are hardcoded
    // to `None` anymore. `--system-prompt`/`--append-system-prompt`,
    // per-execute `--allowed-tools`/`--disallowed-tools`, and `--max-turns` are
    // intentionally NOT exposed as CLI flags: `ExecuteRequest` has no fields
    // for them today, and adding flags with no server-side effect would be
    // inventing behavior the API doesn't back.
    let setup_elapsed = setup_started.elapsed();
    let admission_started = Instant::now();
    terminal.enter(RunStage::Execute);
    let admission = Box::pin(handle_execute(
        data.clone(),
        session_id.clone(),
        web::Json(ExecuteRequest {
            model: model_selection.model.clone(),
            provider: session_model_ref
                .as_ref()
                .map(|target| target.provider.clone())
                .or_else(|| model_selection.provider.clone()),
            model_ref: session_model_ref
                .clone()
                .or_else(|| model_selection.model_ref.clone()),
            skill_mode: args.skill_mode.clone(),
            reasoning_effort,
            client_sync: None,
            // #74: route sub-agent escalations to the off-loop reviewer.
            // Root approvals can still reach the CLI's text prompt.
            no_human_approver: true,
            // No `--budget-*` CLI flags yet (issue #221 follow-up); a headless
            // run gets the config-level `run_budget` default like every other
            // path.
            run_budget: None,
            upstream_retry: None,
            // Headless runs cannot offer an interactive same-run continuation.
            live_bootstrap_resume: false,
            resume_interrupted: false,
        }),
    ));
    let response = match before_stop(&mut stop, admission).await {
        Ok(response) if !response.status().is_success() => {
            if let Some(artifacts) = terminal.artifacts.as_mut() {
                artifacts.rejected(response.status().as_u16());
            }
            return Err(format!("execute rejected: HTTP {}", response.status()));
        }
        Ok(response) => Some(response),
        Err(expired) => {
            timed_out = expired;
            cancelled = true;
            stopping_since = Some(Instant::now());
            invocation.cancel();
            None
        }
    };
    tracing::debug!(target: "bamboo.team_timing", phase = "headless_dispatch",
        setup_us = setup_elapsed.as_micros() as u64,
        admission_us = admission_started.elapsed().as_micros() as u64, "Initial execution requested");
    // Retain this runner's receipt if a follow-on activation replaces the
    // live runner before the execution tree becomes quiescent.
    let mut runner = if let Some(response) =
        response.filter(|_| output.is_machine() || terminal.artifacts.is_some())
    {
        let accepted = body::to_bytes(response.into_body())
            .await
            .ok()
            .and_then(|bytes| serde_json::from_slice::<ExecuteResponse>(&bytes).ok())
            .filter(|response| response.status == "started" && response.session_id == session_id);
        let run_id = accepted.and_then(|response| response.run_id);
        terminal.run_id = run_id.clone();
        if let Some(artifacts) = terminal.artifacts.as_mut() {
            artifacts.started(run_id.clone());
        }
        let runners = data.agent_runners.read().await;
        run_id.and_then(|run_id| {
            runners
                .get(&session_id)
                .filter(|runner| runner.run_id == run_id)
                .cloned()
        })
    } else {
        None
    };

    // A resumed approval can start a new runner for this same prompt.
    // Fold each retired receipt once without retaining past runners or
    // borrowing another activation's usage from the session.
    let mut counted_runs = std::collections::HashSet::new();
    let mut turn_usage = None;
    let mut record_usage = |runner: &bamboo_server::app_state::AgentRunner| {
        if let Some(usage) = runner.terminal_usage() {
            if counted_runs.insert(runner.run_id.clone()) {
                turn_usage
                    .get_or_insert_with(TokenUsage::default)
                    .add_assign(usage);
            }
        }
    };

    // ---- drive the run ----
    // Drain each execution segment to quiescence. When the run pauses on a
    // pending question (e.g. a permission gate, since headless has no UI
    // approver), prompt the operator on the terminal and submit the answer to
    // resume — we do NOT silently bypass. Repeat until the tree finishes with no
    // pending question.
    let mut exit: Result<(), String> = Ok(());
    let mut streamed_tokens = false;
    let mut reasoning_progress = ReasoningProgress::default();
    let mut tool_approvals = ToolApprovals::default();

    let mut checked_stranded_review = false;
    'run: loop {
        let mut saw_terminal = false;
        let mut requested_approvals = std::collections::HashSet::new();
        let mut last_event = Instant::now();
        let mut poll = tokio::time::interval(Duration::from_millis(400));
        let started = Instant::now();

        loop {
            // The terminal event and the last runner's release can arrive
            // in either order. Recheck after both, without a polling delay.
            if builtin_team
                && saw_terminal
                && stopping_since.is_none()
                && last_event.elapsed() <= Duration::from_millis(1200)
                && !invocation.active()
                && events.is_empty()
                && settled_team_reply(&data, &session_id).await
                && events.is_empty()
                && !invocation.active()
            {
                break;
            }
            tokio::select! {
                _ = invocation.runner_retired(), if builtin_team && saw_terminal && stopping_since.is_none() => {}
                expired = &mut stop, if stopping_since.is_none() => {
                    timed_out = expired;
                    cancelled = true;
                    stopping_since = Some(Instant::now());
                    invocation.cancel();
                }
                ev = events.recv() => {
                    match ev {
                        Ok(event) => {
                            last_event = Instant::now();
                            if let Some(artifacts) = terminal.artifacts.as_mut() {
                                artifacts.observe(&event);
                            }
                            if let Some(events) = &control.events {
                                if control.ask_client {
                                    if let AgentEvent::ToolApprovalRequested { tool_call_id, .. } = &event {
                                        requested_approvals.insert(tool_call_id.clone());
                                    }
                                }
                                let _ = events.send(acp::permissions::Frame::Event(event.clone()));
                            }
                            if let Ok(value) = serde_json::to_value(&event) {
                                match value["type"].as_str().unwrap_or("") {
                                    // `need_clarification` also ends this segment: the
                                    // runner is now parked on a pending question.
                                    "complete" | "need_clarification" => saw_terminal = true,
                                    "cancelled" => {
                                        saw_terminal = true;
                                        cancelled = true;
                                        stopping_since.get_or_insert_with(Instant::now);
                                        invocation.cancel();
                                    }
                                    "error" => {
                                        saw_terminal = true;
                                        stopping_since.get_or_insert_with(Instant::now);
                                        invocation.cancel();
                                        exit = Err(value["message"]
                                            .as_str()
                                            .unwrap_or("agent errored")
                                            .to_string());
                                    }
                                    _ => {}
                                }
                                if !terminal.stdout_failed {
                                    let sent = match output {
                                        OutputMode::StreamJson => write_stdout(format_args!("{value}\n")),
                                        OutputMode::Text => print_server_event(&event, &mut streamed_tokens, &mut reasoning_progress, &mut tool_approvals),
                                        OutputMode::Json | OutputMode::Protocol => Ok(()),
                                    };
                                    if sent.is_err() {
                                        terminal.stdout_failed = true;
                                        // The writer may have blocked while the runner finished.
                                        // Keep its outcome and drain any remaining events.
                                        if !saw_terminal && stopping_since.is_none() && invocation.active() {
                                            cancelled = true;
                                            stopping_since = Some(Instant::now());
                                            invocation.cancel();
                                        }
                                    }
                                }
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                            if !saw_terminal {
                                exit = Err("runner event channel closed before completion".into());
                            }
                            break;
                        },
                    }
                }
                _ = poll.tick() => {
                    // A parked root may never publish another terminal event.
                    // Give exact runners a bounded chance to finish persistence
                    // and usage accounting without resuming any parked work.
                    if let Some(since) = stopping_since {
                        if !invocation.active() || since.elapsed() >= Duration::from_secs(5) {
                            break;
                        }
                        continue;
                    }
                    // Startup grace: give the spawn a moment to register the runner.
                    if started.elapsed() < Duration::from_secs(2) {
                        continue;
                    }
                    if !saw_terminal && !invocation.active() {
                        // Broadcast events can lag behind a failed runner.
                        use bamboo_server::app_state::AgentStatus;
                        if let Some(runner) = data.agent_runners.read().await.get(&session_id) {
                            match &runner.status {
                                AgentStatus::Error(message) => exit = Err(message.clone()),
                                AgentStatus::Cancelled => cancelled = true,
                                _ => continue,
                            }
                            break;
                        }
                    }
                    if saw_terminal
                        && last_event.elapsed() > Duration::from_millis(1200)
                        && !invocation.active()
                        && tree_quiescent(&data, &session_id).await
                    {
                        if builtin_team && !terminal.stdout_failed && !checked_stranded_review && events.is_empty() {
                            checked_stranded_review = true;
                            if data.child_completion_coordinator.recover_headless_review(&session_id).await {
                                last_event = Instant::now();
                                continue;
                            }
                        }
                        if builtin_team && (!events.is_empty() || invocation.active()) {
                            continue;
                        }
                        break;
                    }
                }
            }
        }

        // Only an explicitly trusted ACP client can answer a gate from this segment.
        let ask_client = output == OutputMode::Protocol && control.ask_client;
        if cancelled
            || exit.is_err()
            || terminal.stdout_failed
            || (output.is_machine() && (!ask_client || requested_approvals.is_empty()))
        {
            break 'run;
        }
        let (pending, approval) =
            match before_stop(&mut stop, pending_for_cli(&data, &session_id)).await {
                Ok(Ok(Some(question))) => question,
                Ok(Ok(None)) => break 'run,
                Ok(Err(error)) => {
                    exit = Err(error.into());
                    break 'run;
                }
                Err(expired) => {
                    timed_out = expired;
                    cancelled = true;
                    break 'run;
                }
            };

        let answer = async {
            if ask_client {
                if !requested_approvals.contains(&pending.tool_call_id) {
                    return None;
                }
                acp::permissions::ask(
                    control,
                    &session_id,
                    &prompt_id,
                    &pending,
                    approval.as_ref()?,
                )
                .await
            } else {
                prompt_pending_response(&pending).await
            }
        };
        let response = match before_stop(&mut stop, answer).await {
            Ok(response) => response,
            Err(expired) => {
                timed_out = expired;
                cancelled = true;
                break 'run;
            }
        };
        let Some(response) = response else {
            // Either EOF on a TTY or a headless gate with no submittable
            // fail-closed answer (see `HeadlessPromptAction::Abort`). Either way,
            // leave the question unanswered and exit — the gated tool never ran.
            eprintln!("• leaving the question unanswered (headless, fail-closed)");
            break 'run;
        };

        // Re-subscribe before resuming so no event of the resumed segment is lost.
        events = data.get_session_event_sender(&session_id).await.subscribe();
        terminal.enter(RunStage::Respond);
        let decision = match approval.as_ref().map(|a| a.decision(&response)).transpose() {
            Ok(decision) => decision,
            Err(error) => {
                exit = Err(error.into());
                break 'run;
            }
        };
        let denied = ask_client && response == "Deny";
        let respond = Box::pin(async {
            if let Some(decision) = decision {
                use actix_web::ResponseError;
                let http = submit_permission_decision(
                    data.clone(),
                    web::Path::from(session_id.clone()),
                    web::Json(decision),
                )
                .await
                .unwrap_or_else(|error| error.error_response());
                return Ok(http);
            }
            submit_response(
                data.clone(),
                web::Path::from(session_id.clone()),
                web::Json(RespondRequest {
                    response,
                    expected_tool_call_id: Some(pending.tool_call_id.clone()),
                    model: model_selection.model.clone(),
                    provider: session_model_ref
                        .as_ref()
                        .map(|target| target.provider.clone())
                        .or_else(|| model_selection.provider.clone()),
                    model_ref: session_model_ref
                        .clone()
                        .or_else(|| model_selection.model_ref.clone()),
                    reasoning_effort,
                }),
            )
            .await
        });
        let resp = match before_stop(&mut stop, respond).await {
            Ok(response) => response,
            Err(expired) => {
                timed_out = expired;
                cancelled = true;
                break 'run;
            }
        };
        match resp {
            Ok(http) if http.status().is_success() => {
                if approval.is_some() {
                    // A replay receipt can arrive after another surface
                    // resolved the gate. Never wait for a nonexistent runner.
                    let result = body::to_bytes(http.into_body())
                        .await
                        .ok()
                        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok());
                    match result
                        .as_ref()
                        .and_then(|r| r["auto_resume_status"].as_str())
                    {
                        Some(status @ ("started" | "already_running" | "completed")) => {
                            // A denial has no replay to emit the final tool event.
                            if denied {
                                if let Some(events) = &control.events {
                                    let _ = events.send(acp::permissions::Frame::Event(
                                        AgentEvent::ToolError {
                                            tool_call_id: pending.tool_call_id.clone(),
                                            error: "Permission denied".into(),
                                        },
                                    ));
                                }
                            }
                            if status == "completed" {
                                break 'run;
                            }
                            if ask_client {
                                if let Some(previous) = runner.take() {
                                    record_usage(&previous);
                                }
                                let resumed =
                                    result.as_ref().and_then(|r| r["resume"]["run_id"].as_str());
                                runner = data
                                    .agent_runners
                                    .read()
                                    .await
                                    .get(&session_id)
                                    .filter(|r| Some(r.run_id.as_str()) == resumed)
                                    .cloned();
                            }
                        }
                        _ => {
                            exit=Err("Permission decision returned without a confirmed resume. Check the saved session.".into());
                            break 'run;
                        }
                    }
                }
                terminal.enter(RunStage::Agent);
            }
            Ok(http) => {
                if let Some(artifacts) = terminal.artifacts.as_mut() {
                    artifacts.rejected(http.status().as_u16());
                }
                let action = if approval.is_some() {
                    "Permission decision rejected. Check access and the current pending request"
                } else {
                    "respond rejected"
                };
                exit = Err(format!("{action}: HTTP {}", http.status()));
                break 'run;
            }
            Err(error) => {
                exit = Err(format!("respond failed: {error}"));
                break 'run;
            }
        }
    }

    // Machine output may leave the loop at a saved question. Determine the
    // persisted outcome before granting a successful service handoff.
    if cancelled || exit.is_err() {
        invocation.cancel();
    }
    let final_session = data.storage.load_session(&session_id).await.ok().flatten();
    if output.is_machine() {
        terminal.last_response = invocation.last_model_response();
    }
    if matches!(output, OutputMode::Json | OutputMode::StreamJson) {
        terminal.tools = final_session
            .as_ref()
            .and_then(|s| prompt_tools(s, &prompt_id));
    }
    let saved = final_session.as_ref().and_then(saved_interruption);
    cancelled |= matches!(saved, Some(RunStatus::Cancelled));
    let paused = !cancelled && exit.is_ok() && matches!(saved, Some(RunStatus::Paused));
    if paused {
        exit = Err(SAVED_PAUSE.into());
    }

    if builtin_team && exit.is_ok() && !paused && !cancelled {
        if let Some(ReviewDelivery::Pending | ReviewDelivery::Ready) =
            final_session.as_ref().and_then(review_delivery)
        {
            exit = Err("team_delivery: original member update is not acknowledged".into());
        }
    }

    // Finish once per invocation, after any in-process approval resumes.
    // Keep cancellation and the original deadline live through the drain.
    if !cancelled && exit.is_ok() {
        match before_stop(&mut stop, invocation.finish_transient_commands()).await {
            Ok(true) => {}
            Ok(false) => {
                terminal.cleanup_unconfirmed = true;
                exit = Err("transient command cleanup unconfirmed".into());
            }
            Err(expired) => {
                timed_out = expired;
                cancelled = true;
            }
        }
    }
    if timed_out {
        exit = Err(deadline::timeout_message().unwrap_or_else(|| {
            format!(
                "timed out after {}s (cancelled)",
                args.timeout_secs.unwrap_or_default()
            )
        }));
    } else if cancelled && exit.is_ok() {
        exit = Err("run cancelled".into());
    }
    if cancelled || exit.is_err() {
        invocation.cancel();
        if !invocation.drain_commands().await || invocation.active() {
            terminal.cleanup_unconfirmed = true;
            exit = Err(format!(
                "{}; runner or command cleanup unconfirmed",
                exit.err().unwrap_or_else(|| "cancelled".into())
            ));
        }
    }
    if let Some(artifacts) = terminal.artifacts.as_mut() {
        artifacts.record_acceptance_review(
            invocation.acceptance_guidance_after_commands(),
            invocation.acceptance_review_after_commands(),
            invocation.assumption_summary(),
        );
    }
    // ---- final output ----
    let final_reply = final_session
        .as_ref()
        .and_then(|session| prompt_messages(session, &prompt_id))
        .and_then(|messages| {
            messages
                .iter()
                .rev()
                .find(|m| m.role == Role::Assistant && !m.content.is_empty())
        })
        .map(|message| message.content.clone());

    terminal.termination = if timed_out {
        Some(RunStatus::TimedOut)
    } else if cancelled {
        Some(RunStatus::Cancelled)
    } else if paused {
        Some(RunStatus::Paused)
    } else {
        None
    };
    if terminal.artifacts.is_some() {
        terminal.artifact_session = final_session;
    }
    if output.is_machine() || terminal.artifacts.is_some() {
        if let Some(last) = runner {
            record_usage(&last);
        }
        terminal.usage = turn_usage;
    }
    if output.is_machine() {
        terminal.reply = final_reply;
    } else if !terminal.stdout_failed {
        let sent = match final_reply.as_deref() {
            Some(reply) if !streamed_tokens => write_stdout(format_args!("\n{reply}\n")),
            _ => write_stdout(format_args!("\n")),
        };
        if sent.is_err() {
            terminal.stdout_failed = true;
            return exit;
        }
        match &exit {
            Ok(()) => eprintln!("✔ finished"),
            Err(e) => eprintln!("✘ {e}"),
        }
        eprintln!("session: {session_id}");
        eprintln!("continue with: bamboo -p \"<next message>\" -s {session_id}");
    }
    exit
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

fn team_reply_saved(session: &Session) -> bool {
    session.last_run_status().as_deref() == Some("completed")
        && !matches!(
            review_delivery(session),
            Some(ReviewDelivery::Pending | ReviewDelivery::Ready)
        )
        && !session.has_runtime_wait()
        && session.last_run_error().is_none()
        && session.messages.last().is_some_and(|m| {
            m.role == Role::Assistant
                && m.phase
                    .as_ref()
                    .is_none_or(|phase| phase.as_str() == "final_answer")
                && m.tool_calls.as_ref().is_none_or(Vec::is_empty)
                && !m.content.trim().is_empty()
                && !m
                    .metadata
                    .as_ref()
                    .is_some_and(|meta| meta["output_truncated"] == true)
        })
}

async fn settled_team_reply(state: &AppState, session_id: &str) -> bool {
    use bamboo_server::app_state::AgentStatus;
    let Some(run) = state
        .agent_runners
        .read()
        .await
        .get(session_id)
        .filter(|r| matches!(r.status, AgentStatus::Completed))
        .map(|r| r.run_id.clone())
    else {
        return false;
    };
    let Ok(Some(saved)) = state.storage.load_session(session_id).await else {
        return false;
    };
    if !team_reply_saved(&saved) || saved.host_run_id().is_some_and(|id| id != run) {
        return false;
    }
    let Ok(children) = state.storage.list_child_run_statuses(session_id).await else {
        return false;
    };
    children.len() == 2
        && children
            .iter()
            .all(|(_, status)| status.as_deref() == Some("completed"))
        && state
            .agent_runners
            .read()
            .await
            .get(session_id)
            .is_some_and(|r| r.run_id == run && matches!(r.status, AgentStatus::Completed))
}

/// The tree is done when the root runner is not running, the root is not
/// suspended waiting for children, and no child runner is still running.
async fn tree_quiescent(state: &AppState, session_id: &str) -> bool {
    use bamboo_server::app_state::AgentStatus;

    {
        let runners = state.agent_runners.read().await;
        let busy = runners
            .get(session_id)
            .is_some_and(|r| matches!(r.status, AgentStatus::Running | AgentStatus::Pending));
        if busy {
            return false;
        }
    }
    match state.storage.load_session(session_id).await {
        Ok(Some(session)) => session
            .agent_runtime_state
            .as_ref()
            .map(|s| s.waiting_for_children.is_none())
            .unwrap_or(true),
        _ => true,
    }
}

/// The model/provider selection for a headless run, resolved into the fields
/// the execute handler consumes ([`ExecuteRequest::model`],
/// [`ExecuteRequest::provider`], [`ExecuteRequest::model_ref`]).
///
/// Both `model` and `model_ref` are populated for a chosen model so the request
/// is well-formed for either server cascade (`features.provider_model_ref`
/// on/off) and so `model_ref.provider` drives auxiliary-model resolution. What
/// actually makes the pin authoritative, though, is persisting `model_ref` onto
/// the SESSION before execute (see `run`) — session model is ranked first in
/// both cascades, whereas the request's `model` alone is outranked by the
/// provider's configured default in the legacy (default) cascade.
#[derive(Default, Clone, PartialEq, Eq, Debug)]
struct ModelSelection {
    /// Provider name to pass through when no concrete model was chosen. The
    /// handler resolves that provider's configured default model.
    provider: Option<String>,
    /// Bare model id — the legacy cascade's final fallback.
    model: Option<String>,
    /// A fully-resolved provider+model reference — the new cascade's
    /// highest-priority "request" source.
    model_ref: Option<bamboo_domain::ProviderModelRef>,
}

fn resolve_headless_target(
    config: &bamboo_config::Config,
    registry: &std::sync::Arc<bamboo_llm::ProviderRegistry>,
    model_selection: &ModelSelection,
) -> Result<Option<bamboo_domain::ProviderModelRef>, String> {
    let mut session_model_ref = match (
        model_selection.model_ref.clone(),
        model_selection.provider.as_deref(),
    ) {
        (Some(model_ref), _) => Some(model_ref),
        (None, Some(provider)) => {
            let provider = bamboo_engine::model_config_helper::resolve_provider_routing_key(
                config, provider, registry,
            )
            .error_context("resolve headless provider")?;
            let model = bamboo_engine::model_config_helper::get_default_model_for_provider(
                config, &provider,
            )
            .error_context("resolve headless model")?;
            Some(bamboo_domain::ProviderModelRef::new(provider, model))
        }
        (None, None) => None,
    };
    if let Some(target) = session_model_ref.as_mut() {
        target.provider = bamboo_engine::model_config_helper::resolve_provider_routing_key(
            config,
            &target.provider,
            registry,
        )
        .error_context("resolve headless provider")?;
        bamboo_engine::model_config_helper::try_resolve_exact_model(config, registry, target)
            .error_context("admit headless model")?;
    }
    Ok(session_model_ref)
}

/// Reconcile `-m`/`--provider` into a [`ModelSelection`].
///
/// One model grammar for the whole `bamboo` binary — the same
/// bare-model-on-default-provider rule `actor run` already uses:
/// - `-m provider:model`         → ref(provider, model)
/// - `--provider P` + `-m model` → ref(P, model)
/// - `-m model` (bare)           → ref(default_provider, model)
/// - `--provider P` (no `-m`)    → provider = P; `run` then resolves P's
///                                 configured default model and pins that ref
/// - neither                     → all defaults flow from the session/config
///
/// A `provider:model` spec whose provider conflicts with `--provider` is an error.
fn resolve_model_selection(
    model: &Option<String>,
    provider: &Option<String>,
    default_provider: &str,
) -> Result<ModelSelection, String> {
    let cli_provider = provider.as_deref().and_then(bamboo_domain::trim_nonempty);

    // Split an explicit `provider:model` spec, if any — shared grammar (#246).
    let (spec_provider, bare_model) = match model.as_deref() {
        Some(raw) => {
            match crate::model_spec::parse_model_spec(raw).map_err(|e| format!("-m {e}"))? {
                Some(parsed) => (parsed.provider, Some(parsed.model)),
                None => (None, None),
            }
        }
        None => (None, None),
    };

    // Reconcile the provider named inside `-m provider:model` against `--provider`.
    let chosen_provider = match (spec_provider, cli_provider) {
        (Some(a), Some(b)) if !a.eq_ignore_ascii_case(b) => {
            return Err(format!(
                "conflicting providers: -m specifies '{a}', --provider is '{b}' (drop one)"
            ));
        }
        (Some(a), _) => Some(a),
        (None, Some(b)) => Some(b.to_string()),
        (None, None) => None,
    };

    Ok(match (chosen_provider, bare_model) {
        // A model id is present → resolve a concrete provider+model ref (new
        // path) AND carry the bare model as the legacy-path fallback. A bare
        // model with no provider binds to the configured default provider.
        (provider, Some(model)) => {
            let provider = provider.unwrap_or_else(|| default_provider.trim().to_string());
            if provider.is_empty() {
                return Err(format!(
                    "-m '{model}': no provider given and no default provider is configured \
                     (use `provider:model`, add `--provider`, or run `bamboo init`)"
                ));
            }
            ModelSelection {
                provider: None,
                model: Some(model.clone()),
                model_ref: Some(bamboo_domain::ProviderModelRef::new(provider, model)),
            }
        }
        // Provider only → the handler picks that provider's default model.
        (Some(provider), None) => ModelSelection {
            provider: Some(provider),
            model: None,
            model_ref: None,
        },
        // Nothing specified → session/config defaults flow unchanged.
        (None, None) => ModelSelection::default(),
    })
}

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

/// Permission questions use a successful ToolComplete envelope before execution.
/// Trust the executor notification and result metadata, never tool output text.
#[derive(Default)]
struct ToolApprovals(std::collections::HashSet<String>);

impl ToolApprovals {
    fn observe(&mut self, event: &AgentEvent) -> bool {
        match event {
            AgentEvent::ToolApprovalRequested { tool_call_id, .. } => {
                // Display redaction may strip the result's display preference.
                self.0.insert(tool_call_id.clone());
            }
            AgentEvent::ToolStart { tool_call_id, .. }
            | AgentEvent::ToolError { tool_call_id, .. } => {
                self.0.remove(tool_call_id);
            }
            AgentEvent::ToolComplete {
                tool_call_id,
                result,
            } => {
                let requested = self.0.remove(tool_call_id);
                return result.success
                    && (requested
                        || result.display_preference.as_deref() == Some("request_permissions"));
            }
            _ => {}
        }
        false
    }
}

/// Pretty-print one server event. Child streams use a separate gutter.
fn print_server_event(
    event: &AgentEvent,
    streamed_tokens: &mut bool,
    reasoning_progress: &mut ReasoningProgress,
    tools: &mut ToolApprovals,
) -> std::io::Result<()> {
    let completion = |success: bool, pending: bool| match (success, pending) {
        (false, _) => "✘ tool error",
        (true, true) => "⏸ waiting for approval",
        (true, false) => "✔ tool done",
    };
    let pending = tools.observe(event);
    match event {
        AgentEvent::Token { content } => {
            *streamed_tokens = true;
            write_stdout(format_args!("{content}"))?;
        }
        AgentEvent::ReasoningToken { content } => reasoning_progress.observe(content),
        AgentEvent::ToolStart { tool_name, .. } => eprintln!("\n⚙ {tool_name}"),
        AgentEvent::ToolComplete { result, .. } => {
            eprintln!("{}", completion(result.success, pending))
        }
        AgentEvent::ToolError { error, .. } => eprintln!("✘ tool error: {error}"),
        AgentEvent::SubAgentStarted {
            child_session_id, ..
        } => eprintln!("\n┌ actor {child_session_id} started"),
        AgentEvent::SubAgentCompleted {
            child_session_id,
            status,
            ..
        } => eprintln!("└ actor {child_session_id} {status}"),
        AgentEvent::SubAgentEvent { event, .. } => {
            // Legacy child events do not share the root call-ID namespace.
            match event.as_ref() {
                AgentEvent::Token { content } => {
                    write_stdout(format_args!("{content}"))?;
                }
                AgentEvent::ToolStart { tool_name, .. } => eprintln!("\n│ ⚙ {tool_name}"),
                AgentEvent::ToolComplete { result, .. } => eprintln!(
                    "│ {}",
                    completion(
                        result.success,
                        result.display_preference.as_deref() == Some("request_permissions")
                    )
                ),
                _ => {}
            }
        }
        AgentEvent::Error { message, .. } => eprintln!("\n✘ {message}"),
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_agent_core::PendingQuestion;

    #[test]
    fn prompt_tools_matches_results_only_to_this_prompts_calls() {
        use bamboo_agent_core::tools::ToolCall;

        let call = |id: &str| ToolCall::function(id, "Read", "{}");
        let mut session = Session::new("fixture", "model");
        session.add_message(Message::assistant("", Some(vec![call("old")])));
        let prompt = Message::user("read the files");
        let id = prompt.id.clone();
        session.add_message(prompt);
        session.add_message(Message::assistant("", Some(vec![call("a"), call("b")])));
        session.add_message(Message::tool_result("old", "unrelated"));
        session.add_message(Message::tool_result_with_status("b", "failed", false));
        session.add_message(Message::assistant("I will read it now", None));
        assert_eq!(
            prompt_tools(&session, &id),
            Some(PromptTools {
                calls: 2,
                pending: 1,
                failed: Some(1)
            })
        );
        session.add_message(Message::tool_result("a", "done"));
        assert_eq!(
            prompt_tools(&session, &id),
            Some(PromptTools {
                calls: 2,
                pending: 0,
                failed: Some(1)
            })
        );
        // Duplicate results cannot double-count a failure. Legacy results
        // without a status settle a call but cannot establish a failure count.
        session.add_message(Message::tool_result_with_status("b", "duplicate", false));
        assert_eq!(prompt_tools(&session, &id).unwrap().failed, Some(1));
        session.add_message(Message::assistant("", Some(vec![call("b")])));
        let mut unknown = Message::tool_result("b", "opaque");
        unknown.tool_success = None;
        session.add_message(unknown);
        assert_eq!(
            prompt_tools(&session, &id),
            Some(PromptTools {
                calls: 3,
                pending: 0,
                failed: None
            })
        );
        session.add_message(Message::user("later request"));
        session.add_message(Message::assistant("later reply", Some(vec![call("next")])));
        assert_eq!(prompt_tools(&session, &id).unwrap().calls, 3);
        assert_eq!(
            prompt_messages(&session, &id)
                .unwrap()
                .last()
                .unwrap()
                .content,
            "opaque"
        );
        assert_eq!(prompt_tools(&session, "missing"), None);
    }

    #[test]
    fn legacy_approval_blocks_only_the_current_parked_tool() {
        use bamboo_agent_core::tools::ToolCall;
        let mut session = Session::new("legacy", "model");
        let prompt = Message::user("first");
        let id = prompt.id.clone();
        session.add_message(prompt);
        let call = ToolCall::function("call-1", "Bash", "{}");
        session.add_message(Message::assistant("", Some(vec![call])));
        let marker = r#"{"status":"awaiting_permission_approval"}"#;
        session.add_message(Message::tool_result("call-1", marker));
        // An ordinary tool returning the same text is not a parked gate.
        assert!(saved_approval(&session).is_none());
        session.pending_question = Some(permission_gate());
        let mut terminal = StreamResult::default();
        assert_eq!(
            terminal
                .check_saved_approval(&session, OutputMode::Json)
                .unwrap_err(),
            SAVED_PAUSE
        );
        assert!(matches!(terminal.termination, Some(RunStatus::Paused)));
        assert!(terminal.run_id.is_none());
        assert_eq!(
            prompt_tools(&session, &id),
            Some(PromptTools {
                calls: 1,
                pending: 1,
                failed: Some(0)
            })
        );
        // A newer clarification reusing the ID wins. A marker on an
        // unrelated call also cannot keep the old gate alive.
        session.add_message(Message::tool_result("call-1", "clarify"));
        session.add_message(Message::tool_result("other", marker));
        assert!(saved_approval(&session).is_none());
        assert_eq!(prompt_tools(&session, &id).unwrap().pending, 0);
    }

    #[test]
    fn canonical_permission_modes_are_accepted() {
        for (name, mode) in [
            ("default", PermissionMode::Default),
            ("plan", PermissionMode::Plan),
            ("accept-edits", PermissionMode::AcceptEdits),
            ("dont-ask", PermissionMode::DontAsk),
            ("bypass", PermissionMode::BypassPermissions),
            ("auto", PermissionMode::Auto),
        ] {
            assert_eq!(parse_permission_mode(name), Ok(mode));
        }
    }

    #[test]
    fn approval_progress_is_scoped_to_one_call_and_survives_display_redaction() {
        let mut tools = ToolApprovals::default();
        let finish = |id: &str, result| AgentEvent::ToolComplete {
            tool_call_id: id.into(),
            result,
        };
        let hidden = || bamboo_domain::ToolResult::text(true, "Tool result hidden");
        tools.observe(&AgentEvent::ToolApprovalRequested {
            tool_call_id: "gate".into(),
            tool_name: "Write".into(),
            parameters: serde_json::json!({}),
        });
        assert!(!tools.observe(&finish("other", hidden())));
        assert!(tools.observe(&finish("gate", hidden())));
        assert!(!tools.observe(&finish("gate", hidden())));
        // A missing notification can still be identified by executor metadata.
        let tagged = |success| {
            bamboo_domain::ToolResult::text(success, "fixture")
                .with_display_preference("request_permissions")
        };
        assert!(tools.observe(&finish("gate", tagged(true))));
        assert!(!tools.observe(&finish("gate", tagged(false))));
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

#[cfg(test)]
#[test]
fn early_team_exit_requires_a_durable_complete_final_reply() {
    let mut root = Session::new("root", "model");
    root.add_message(Message::user("test"));
    assert!(!team_reply_saved(&root));
    root.add_message(Message::assistant("answer", None));
    assert!(!team_reply_saved(&root));
    root.set_last_run_status("completed");
    assert!(team_reply_saved(&root));
    root.metadata.insert(
        "runtime.suspend_reason".into(),
        "waiting_for_children".into(),
    );
    assert!(!team_reply_saved(&root));
    root.metadata.remove("runtime.suspend_reason");
    root.messages.last_mut().unwrap().metadata =
        Some(serde_json::json!({"output_truncated": true}));
    assert!(!team_reply_saved(&root));
    root.add_message(Message::assistant("", None));
    assert!(!team_reply_saved(&root));
    root.add_message(Message::user("next"));
    assert!(!team_reply_saved(&root));
}
