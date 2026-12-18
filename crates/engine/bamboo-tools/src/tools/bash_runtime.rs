use crate::local_task_resources::{
    InitialHandoff, InitialWait, LocalTaskResources, ManagedBashChild, ResourceTask,
};
use bamboo_agent_core::{AgentEvent, BashCompletionInfo, BashCompletionSink};
use bamboo_infrastructure::process::{
    build_command_environment, decode_process_line_lossy, hide_window_for_tokio_command,
    preferred_bash_shell, trace_windows_command, CommandEnvironmentDiagnostics,
};
use dashmap::DashMap;
use regex::Regex;
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncWriteExt;
use tokio::io::BufReader;
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::mpsc;
use tokio::sync::Mutex;
use tokio::sync::Notify;
use tokio::time::{sleep, timeout, Duration, Instant};
use tracing::warn;

use super::exec_command::{pump_polled_stream, PolledShellState};
use super::project_shell::{ProjectShell, SHELL_PATH};

/// Per-stream line cap for a background shell's captured output, AND for the
/// foreground promotion-seed buffers (`bash.rs`). Shared so a chatty command
/// can't balloon memory before it promotes (issue #84, phase 2d).
pub(crate) const MAX_OUTPUT_LINES: usize = 20_000;
pub(crate) const COMPLETED_SESSION_TTL_SECS: u64 = 300;
/// Trailing captured lines carried on a background-Bash completion push so the
/// model sees the result without a mandatory `BashOutput` round-trip (issue #84
/// Phase 2b follow-up). The full output is still available via `BashOutput`.
const COMPLETION_TAIL_LINES: usize = 50;
/// Byte ceiling on that tail; the most recent bytes are kept (front-trimmed on a
/// char boundary) so a chatty final line can't bloat the injected message.
const COMPLETION_TAIL_MAX_BYTES: usize = 4096;
/// Upper bound on a single `write_stdin` so a wedged consumer (full pipe
/// buffer, child not draining) cannot pin the stdin mutex — and thus block any
/// queued writer — indefinitely. A timeout surfaces a clear error instead.
const STDIN_WRITE_TIMEOUT: Duration = Duration::from_secs(30);
type PolledCapture = (Arc<PolledShellState>, Arc<Mutex<Option<ChildStdin>>>);

#[derive(Debug)]
pub struct ShellSession {
    pub id: String,
    pub command: String,
    /// Bamboo session id that owns this background shell, if any. Set from the
    /// dispatch context (issue #84, phase 2a) so the registry can be queried
    /// per-session. `None` means the shell is untagged (e.g. spawned from tests).
    pub session_id: Option<String>,
    pub environment: CommandEnvironmentDiagnostics,
    /// Pull-based exec sessions retain their owner but do not participate in
    /// legacy Bash completion notifications or end-of-turn suspension.
    pub(crate) polled: Option<Arc<PolledShellState>>,
    resource_owner_id: Option<uuid::Uuid>,
    pub(crate) initial_handoff: Option<Arc<InitialHandoff>>,
    initial_cancelled: Arc<AtomicBool>,
    /// Kill request for the still-running child. The child handle itself is owned
    /// by the completion task, which awaits its exit via `child.wait()` (truly
    /// event-driven — no polling). Because that task holds the handle across the
    /// await, a kill cannot lock the handle without deadlocking; instead `kill()`
    /// fires this `Notify` and the completion task's `select!` reaps the child.
    kill_notify: Arc<Notify>,
    /// Retained stdin handle for an interactive shell (issue #89). `Some` only
    /// when the shell was spawned with `interactive: true` (a piped stdin);
    /// `None` for every non-interactive shell so the default EOF-on-read
    /// behavior is byte-for-byte unchanged. Guarded by a Mutex so `write_stdin`
    /// can borrow it without racing the completion poll.
    stdin: Arc<Mutex<Option<ChildStdin>>>,
    output: Arc<Mutex<Vec<String>>>,
    base_index: Arc<Mutex<usize>>,
    running: Arc<AtomicBool>,
    exit_code: Arc<Mutex<Option<i32>>>,
}

impl ShellSession {
    pub(crate) async fn wait_for_polled_output(&self, yield_time_ms: u64) {
        let deadline = Instant::now() + Duration::from_millis(yield_time_ms);
        let wait = self
            .polled
            .as_ref()
            .expect("validated exec session")
            .wait_until(deadline);
        let resources = LocalTaskResources::current()
            .filter(|scope| self.resource_owner_id == Some(scope.identity().owner_id));
        if let Some(resources) = resources {
            resources.observe_shell_wait(deadline, wait).await;
        } else {
            wait.await;
        }
    }

    pub fn is_model_polled(&self) -> bool {
        self.polled.is_some()
    }

    pub fn status(&self) -> &'static str {
        if self.running.load(Ordering::Relaxed) {
            "running"
        } else {
            "completed"
        }
    }

    pub async fn exit_code(&self) -> Option<i32> {
        *self.exit_code.lock().await
    }

    pub async fn read_output_since(
        &self,
        cursor: usize,
        filter: Option<&Regex>,
    ) -> (Vec<String>, usize, usize) {
        let output = self.output.lock().await;
        let base_index = self.base_index.lock().await;

        let base = *base_index;
        let effective_cursor = cursor.max(base);
        let dropped_lines = effective_cursor.saturating_sub(cursor);
        let start = effective_cursor.saturating_sub(base);
        let new_lines = if start >= output.len() {
            Vec::new()
        } else {
            output[start..]
                .iter()
                .filter(|line| filter.map(|re| re.is_match(line)).unwrap_or(true))
                .cloned()
                .collect()
        };

        let next_cursor = base + output.len();
        (new_lines, next_cursor, dropped_lines)
    }

    /// Request termination of the background shell. Flips `running` optimistically
    /// so [`Self::status`] reflects the kill immediately, then signals the
    /// completion task (the sole owner of the child handle) to `start_kill` and
    /// reap. The real exit code + the completion event/push are recorded by that
    /// task when the process is reaped. Never locks the child handle — see
    /// [`ShellSession::kill_notify`].
    #[allow(clippy::unused_async)] // async kept: callers `.await` it; symmetry with the other handle ops.
    pub async fn kill(&self) -> Result<(), String> {
        if self.environment.source
            == bamboo_infrastructure::process::CommandEnvironmentSource::ProjectSandbox
        {
            // The retained group owner certifies stop after it reaps and drains.
            self.kill_notify.notify_one();
            return Ok(());
        }
        self.running.store(false, Ordering::Relaxed);
        if let Some(owner) = &self.initial_handoff {
            owner.start_kill().map_err(|error| error.to_string())?;
        }
        self.kill_notify.notify_one();
        Ok(())
    }

    pub(super) fn request_owned_exec_stop(&self) -> bool {
        if let Some(owner) = &self.initial_handoff {
            return owner.request_delivered_stop();
        }
        // Scoped exec commands already retain containment in the completion task.
        self.kill_notify.notify_one();
        true
    }

    pub(crate) fn cancel_initial(&self) {
        self.initial_cancelled.store(true, Ordering::Release);
        if let Some(owner) = &self.initial_handoff {
            owner.cancel();
        }
        self.kill_notify.notify_one();
    }

    pub(crate) fn deliver_initial(&self) -> Result<Option<std::process::ExitStatus>, String> {
        self.initial_handoff.as_ref().map_or(Ok(None), |owner| {
            owner.deliver().map_err(|error| error.to_string())
        })
    }

    /// Write `data` to the shell's retained stdin pipe (issue #89). When
    /// `append_newline` is true a trailing `\n` is appended so the input is
    /// delivered as a complete line (e.g. to satisfy a line-oriented prompt).
    ///
    /// Returns a clear error — never panics — when the shell was NOT spawned
    /// interactive (no stdin pipe to write to) or when the write/flush fails
    /// (the process has exited and the pipe is closed). Callers must not treat
    /// either case as fatal: a non-interactive shell simply has no stdin, and an
    /// exited shell's pipe is gone.
    pub async fn write_stdin(&self, data: &str, append_newline: bool) -> Result<(), String> {
        let mut guard = self.stdin.lock().await;
        let stdin = guard.as_mut().ok_or_else(|| {
            format!(
                "Shell '{}' has no interactive stdin pipe. Use exec_command with interactive=true for commands that need input.",
                self.id,
            )
        })?;
        let mut bytes = data.as_bytes().to_vec();
        if append_newline {
            bytes.push(b'\n');
        }
        // Bound the write+flush so a consumer that has stopped reading (full
        // pipe buffer) cannot hold the stdin mutex — and thus block any queued
        // writer — forever. A timeout surfaces a clear error instead of a hang.
        timeout(STDIN_WRITE_TIMEOUT, stdin.write_all(&bytes))
            .await
            .map_err(|_| {
                format!(
                    "Timed out after {}s writing to stdin of shell '{}' (consumer not draining)",
                    STDIN_WRITE_TIMEOUT.as_secs(),
                    self.id
                )
            })?
            .map_err(|e| format!("Failed to write to stdin of shell '{}': {}", self.id, e))?;
        timeout(STDIN_WRITE_TIMEOUT, stdin.flush())
            .await
            .map_err(|_| {
                format!(
                    "Timed out after {}s flushing stdin of shell '{}'",
                    STDIN_WRITE_TIMEOUT.as_secs(),
                    self.id
                )
            })?
            .map_err(|e| format!("Failed to flush stdin of shell '{}': {}", self.id, e))?;
        Ok(())
    }

    /// Close the retained stdin pipe (issue #89), sending end-of-file to the
    /// child. Dropping the `ChildStdin` handle closes the pipe's write end, so
    /// a consumer that reads stdin until EOF (e.g. `cat`, `sort`, a REPL) can
    /// terminate normally instead of running until killed.
    ///
    /// Idempotent: a no-op on a non-interactive shell (stdin was already
    /// `None`) or one whose stdin was already closed. Returns `true` when a
    /// handle was actually taken (i.e. this was an interactive shell whose
    /// stdin was still open), `false` otherwise, so callers can distinguish.
    pub async fn close_stdin(&self) -> bool {
        self.stdin.lock().await.take().is_some()
    }

    pub(super) async fn stdin_is_open(&self) -> bool {
        self.stdin.lock().await.is_some()
    }

    pub(super) fn stdin_is_known_closed(&self) -> bool {
        self.stdin.try_lock().is_ok_and(|stdin| stdin.is_none())
    }
}

fn sessions() -> &'static DashMap<String, Arc<ShellSession>> {
    static SESSIONS: OnceLock<DashMap<String, Arc<ShellSession>>> = OnceLock::new();
    SESSIONS.get_or_init(DashMap::new)
}

async fn push_line(output: &Arc<Mutex<Vec<String>>>, base_index: &Arc<Mutex<usize>>, line: String) {
    let mut buffer = output.lock().await;
    buffer.push(line);
    if buffer.len() > MAX_OUTPUT_LINES {
        let overflow = buffer.len() - MAX_OUTPUT_LINES;
        buffer.drain(0..overflow);
        let mut base = base_index.lock().await;
        *base += overflow;
    }
}

async fn pump_stream_lines<T>(
    stream_name: &'static str,
    reader: T,
    output: Arc<Mutex<Vec<String>>>,
    base_index: Arc<Mutex<usize>>,
) where
    T: tokio::io::AsyncRead + Unpin,
{
    let mut reader = BufReader::new(reader);
    let mut line_bytes = Vec::new();

    loop {
        line_bytes.clear();
        match reader.read_until(b'\n', &mut line_bytes).await {
            Ok(0) => break,
            Ok(_) => {
                let line = decode_process_line_lossy(&mut line_bytes);
                push_line(&output, &base_index, line).await;
            }
            Err(e) => {
                warn!("Background shell {stream_name} read failed: {e}");
                break;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn spawn_background(
    command: &str,
    cwd: Option<&Path>,
    event_tx: Option<mpsc::Sender<AgentEvent>>,
    session_id: Option<String>,
    interactive: bool,
    bash_completion_sink: Option<Arc<dyn BashCompletionSink>>,
) -> Result<Arc<ShellSession>, String> {
    spawn_background_with_capture(
        command,
        cwd,
        event_tx,
        session_id,
        interactive,
        bash_completion_sink,
        None,
        None,
    )
    .await
}

pub(crate) async fn spawn_polled(
    command: &str,
    cwd: &Path,
    event_tx: Option<mpsc::Sender<AgentEvent>>,
    session_id: String,
    interactive: bool,
    state: Arc<PolledShellState>,
    policy: Option<ProjectShell>,
) -> Result<Arc<ShellSession>, String> {
    let prepared = match policy {
        Some(policy) => Some(policy.prepare(cwd, command).await?),
        None => None,
    };
    spawn_background_with_capture(
        command,
        Some(cwd),
        event_tx,
        Some(session_id),
        interactive,
        None,
        Some(state),
        prepared,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn spawn_background_with_capture(
    command: &str,
    cwd: Option<&Path>,
    event_tx: Option<mpsc::Sender<AgentEvent>>,
    session_id: Option<String>,
    interactive: bool,
    bash_completion_sink: Option<Arc<dyn BashCompletionSink>>,
    polled: Option<Arc<PolledShellState>>,
    project_shell: Option<(Command, tempfile::TempDir)>,
) -> Result<Arc<ShellSession>, String> {
    let evaluation = super::exec_command::evaluation::enabled();
    if evaluation && (project_shell.is_some() || polled.is_none()) {
        return Err("Evaluation permits only the isolated command launcher".into());
    }
    let (mut cmd, environment, scratch) = if let Some((cmd, scratch)) = project_shell {
        (
            cmd,
            CommandEnvironmentDiagnostics::project_sandbox(SHELL_PATH),
            Some(scratch),
        )
    } else {
        let (mut cmd, diagnostics) = if evaluation {
            (
                super::exec_command::evaluation::launcher(cwd, command)?,
                CommandEnvironmentDiagnostics::evaluation_launcher(SHELL_PATH),
            )
        } else {
            let shell = preferred_bash_shell();
            trace_windows_command(
                "agent.bash.background",
                &shell.program,
                [shell.arg, command],
            );
            let overrides = bamboo_llm::Config::current_env_vars();
            let prepared_env = build_command_environment(&overrides).await;
            let mut cmd = Command::new(&shell.program);
            hide_window_for_tokio_command(&mut cmd);
            if let Some(cwd) = cwd {
                cmd.current_dir(cwd);
            }
            prepared_env.apply_to_tokio_command(&mut cmd);
            cmd.arg(shell.arg).arg(command);
            (cmd, prepared_env.diagnostics)
        };
        if evaluation && polled.as_ref().is_some_and(|state| state.service) {
            cmd.env("BAMBOO_EVALUATION_SERVICE", "1");
        }
        // Only ordinary commands, never confined project shells.
        if let Some(scope) = super::exec_command::ExecCommandScope::current() {
            cmd.env_remove("BAMBOO_COMPARE_PY");
            if let Some(path) = session_id.as_deref().and_then(|id| scope.comparison(id)) {
                cmd.env("BAMBOO_COMPARE_PY", path);
            }
            if let Some(path) = session_id.as_deref().and_then(|id| scope.input_copy(id)) {
                cmd.env("BAMBOO_INPUT_COPY", path);
            }
        }
        (cmd, diagnostics, None)
    };
    // Interactive (issue #89): a piped stdin lets callers feed input over time
    // via `write_stdin`/BashInput. Non-interactive keeps `Stdio::null()` so a
    // command that reads stdin gets immediate EOF — the default behavior is
    // byte-for-byte unchanged for every existing path.
    if interactive {
        cmd.stdin(Stdio::piped());
    } else {
        cmd.stdin(Stdio::null());
    }
    cmd.stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let shell_id = uuid::Uuid::new_v4().to_string();
    // Keep containment through natural leader exit. Waiting until prompt
    // completion to signal an already-reaped PID could hit a recycled group.
    let transient = polled
        .as_ref()
        .is_some_and(|state| state.is_headless() && !state.service);
    let private_owner =
        ((scratch.is_some() || transient) && LocalTaskResources::current().is_none()).then(|| {
            LocalTaskResources::new(
                session_id.as_deref().expect("owned shell session"),
                &shell_id,
                chrono::Utc::now(),
            )
        });
    if polled.is_some() && super::exec_command::ExecCommandScope::stopped() {
        return Err("Exec command cancelled before spawn".into());
    }
    let mut child = if let Some(owner) = &private_owner {
        owner
            .scope(async { ManagedBashChild::spawn(&mut cmd) })
            .await
    } else if polled.is_some() {
        ManagedBashChild::spawn_polled(&mut cmd)
    } else {
        ManagedBashChild::spawn(&mut cmd)
    }
    .map_err(|e| format!("Failed to spawn background shell: {}", e))?;
    let initial_handoff = child.initial_handoff();

    let stdout = child
        .take_stdout()
        .ok_or_else(|| "Failed to capture shell stdout".to_string())?;
    let stderr = child
        .take_stderr()
        .ok_or_else(|| "Failed to capture shell stderr".to_string())?;
    // Only take (and store) the stdin handle when spawned interactive; a
    // non-interactive child never has a stdin pipe to take.
    let stdin_handle = if interactive {
        child.take_stdin()
    } else {
        None
    };

    let output = Arc::new(Mutex::new(Vec::new()));
    let base_index = Arc::new(Mutex::new(0usize));
    let running = Arc::new(AtomicBool::new(true));
    let exit_code = Arc::new(Mutex::new(None));
    let kill_notify = Arc::new(Notify::new());
    let initial_cancelled = Arc::new(AtomicBool::new(false));

    let session = Arc::new(ShellSession {
        id: shell_id.clone(),
        command: command.to_string(),
        session_id,
        environment,
        polled: polled.clone(),
        resource_owner_id: LocalTaskResources::current().map(|scope| scope.identity().owner_id),
        initial_handoff,
        initial_cancelled: initial_cancelled.clone(),
        kill_notify: kill_notify.clone(),
        stdin: Arc::new(Mutex::new(stdin_handle)),
        output: output.clone(),
        base_index: base_index.clone(),
        running: running.clone(),
        exit_code: exit_code.clone(),
    });

    let stdout_pump = {
        let output = output.clone();
        let base_index = base_index.clone();
        let polled = polled.clone();
        ResourceTask::spawn(async move {
            if let Some(state) = polled {
                pump_polled_stream(stdout, state).await;
            } else {
                pump_stream_lines("stdout", stdout, output, base_index).await;
            }
        })
        .map_err(|error| error.to_string())?
    };

    let stderr_pump = {
        let output = output.clone();
        let base_index = base_index.clone();
        let polled = polled.clone();
        ResourceTask::spawn(async move {
            if let Some(state) = polled {
                pump_polled_stream(stderr, state).await;
            } else {
                pump_stream_lines("stderr", stderr, output, base_index).await;
            }
        })
        .map_err(|error| error.to_string())?
    };

    // Publish the cache entry before a fast completion can remove it.
    sessions().insert(shell_id.clone(), session.clone());
    if let Err(error) = spawn_completion_poll(
        child,
        kill_notify,
        shell_id.clone(),
        command.to_string(),
        running,
        exit_code,
        output.clone(),
        session.session_id.clone(),
        event_tx,
        bash_completion_sink,
        vec![stdout_pump, stderr_pump],
        polled.map(|state| (state, session.stdin.clone())),
        initial_cancelled,
        scratch,
        private_owner,
    ) {
        sessions().remove(&shell_id);
        return Err(error);
    }
    if session.polled.is_some() {
        super::exec_command::ExecCommandScope::register(&session);
    }
    Ok(session)
}

/// Shared completion-poll task. Polls the child until it exits, then sets the
/// exit code/running flags, emits a `BashCompleted` event (when a sender is
/// wired), pushes a loop-facing completion into the owning session via
/// `bash_completion_sink` (when wired and the shell is session-tagged), and GCs
/// the shell from the registry after the TTL. Used by both [`spawn_background`]
/// and [`adopt_running_child`] so the poll/emit logic is never duplicated
/// (issue #84, phase 2d + Phase 2b follow-up).
#[allow(clippy::too_many_arguments)]
fn spawn_completion_poll(
    mut child: ManagedBashChild,
    kill_notify: Arc<Notify>,
    shell_id: String,
    command: String,
    running: Arc<AtomicBool>,
    exit_code: Arc<Mutex<Option<i32>>>,
    output: Arc<Mutex<Vec<String>>>,
    session_id: Option<String>,
    event_tx: Option<mpsc::Sender<AgentEvent>>,
    bash_completion_sink: Option<Arc<dyn BashCompletionSink>>,
    // Stdout/stderr pump task handles. Awaited (bounded) before reading the
    // completion tail so it reflects the fully-drained output — observing exit
    // can race the pumps that are still flushing the final lines.
    pump_handles: Vec<ResourceTask<()>>,
    polled: Option<PolledCapture>,
    initial_cancelled: Arc<AtomicBool>,
    scratch: Option<tempfile::TempDir>,
    private_owner: Option<LocalTaskResources>,
) -> Result<(), String> {
    let session_id_for_gc = shell_id.clone();
    let bash_id_for_event = shell_id.clone();
    let bash_id_for_sink = shell_id;
    let command_for_event = command.clone();
    let command_for_sink = command;
    let owned = LocalTaskResources::current().is_some();
    ResourceTask::spawn(async move {
        // Event-driven exit detection: await the process directly (`child.wait()`
        // is OS-notified via tokio's process driver — no polling). A kill request
        // (`kill_notify`, fired by `ShellSession::kill`) races the natural exit via
        // `select!`; whichever wins, we then reap and read the exit status. This
        // task owns the child handle, so no lock is contended and no killer blocks.
        let prepared = tokio::select! {
            result = child.prepare_initial_wait() => result,
            _ = kill_notify.notified() => {
                let _ = child.start_kill();
                Ok(InitialWait::NeedWait)
            }
        };
        let mut pump_handles = Some(pump_handles);
        let wait_result = match prepared {
            Ok(InitialWait::Reaped(result)) => result,
            Ok(InitialWait::NaturalPending) => {
                // WNOWAIT pins the leader during the terminal capture proposal.
                // Initial delivery itself must perform the actual leader reap.
                if let Some((state, _)) = &polled {
                    let owner = child.initial_handoff().expect("pending initial owner");
                    let drain = drain_polled_capture(&mut pump_handles, state);
                    tokio::pin!(drain);
                    tokio::select! {
                        _ = drain.as_mut() => {
                            child.mark_initial_capture_ready();
                            child.wait().await
                        }
                        _ = owner.resolved() => {
                            // A running result can be delivered during the pipe
                            // grace. Reap now, preserving the existing prompt
                            // process-exited observation and the same 2s drain.
                            let result = child.wait().await;
                            if result.is_ok() {
                                state.mark_process_exited();
                            }
                            drain.await;
                            result
                        }
                    }
                } else {
                    unreachable!("initial ownership requires polled capture")
                }
            }
            Ok(InitialWait::NeedWait) => child.wait().await,
            Err(error) => {
                if let Some((state, _)) = &polled {
                    state
                        .record_error(format!("Shell exit observation failed: {error}"))
                        .await;
                }
                let _ = child.start_kill();
                child.wait().await
            }
        };
        if wait_result.is_ok() {
            if let Some((state, _)) = &polled {
                state.mark_process_exited();
            }
        }
        // Test-only failure is injected after actual OS cleanup and reap.
        // It exercises readout without replacing real process ownership.
        #[cfg(test)]
        let wait_result = wait_result.and_then(|status| {
            if let Some((state, _)) = &polled {
                state.test_cleanup_after_reap()?;
            }
            Ok(status)
        });
        let mut cleanup_error = wait_result
            .as_ref()
            .err()
            .map(|error| format!("Shell wait failed: {error}"));
        let (mut status_str, exit_code_value) = match wait_result {
            Ok(status) => {
                let code = status.code();
                // `code.is_none()` ⇒ terminated by signal (our SIGKILL, or an
                // external one) ⇒ "killed"; otherwise a normal exit ⇒ "completed".
                (
                    if code.is_none() {
                        "killed"
                    } else {
                        "completed"
                    },
                    code,
                )
            }
            Err(_) => ("error", None),
        };
        if let Some((state, stdin)) = &polled {
            // Publish terminal status only after both streams reach EOF. The
            // model must not receive a final marker before the last output.
            // A legacy shell may exit while a descendant still holds its pipes
            // open. Stop capture cooperatively after a bounded grace period,
            // then join the same futures so no pump is detached or abandoned.
            drain_polled_capture(&mut pump_handles, state).await;
            if let Some(scratch) = scratch {
                // Removing a command's scratch tree is blocking filesystem IO.
                // Retain its process owner until this last cleanup is observed.
                let closed = tokio::task::spawn_blocking(move || scratch.close())
                    .await
                    .map_err(std::io::Error::other)
                    .flatten();
                if let Err(error) = closed {
                    let message = format!("Shell scratch cleanup failed: {error}");
                    if let Some(owner) = private_owner.or_else(LocalTaskResources::current) {
                        owner.record_unconfirmed(message.clone());
                    }
                    cleanup_error = Some(match cleanup_error {
                        Some(previous) => format!("{previous}. {message}"),
                        None => message,
                    });
                }
            }
            if let Some(error) = cleanup_error {
                status_str = "error";
                state.record_cleanup_error(error).await;
            }
            state.finish(status_str, exit_code_value).await;
            stdin.lock().await.take();
        }
        *exit_code.lock().await = exit_code_value;
        running.store(false, Ordering::Relaxed);

        // Phase 1 (issue #84): emit a completion signal so clients can react
        // to a long-running background command finishing. This is the ONLY
        // chance to deliver the signal — the poll task emits exactly once,
        // then sleeps the GC TTL and removes the shell. A non-blocking
        // `try_send` would silently drop it under a saturated event channel,
        // so we bound the await instead (500ms) and fall back to a visible
        // `warn!` if the channel stays full or closed.
        if let Some(tx) = &event_tx {
            let event = AgentEvent::BashCompleted {
                bash_id: bash_id_for_event,
                command: command_for_event,
                exit_code: exit_code_value,
                status: status_str.to_string(),
            };
            if timeout(Duration::from_millis(500), tx.send(event))
                .await
                .is_err()
            {
                warn!(
                    bash_id = %session_id_for_gc,
                    "BashCompleted signal dropped (event channel saturated or closed after 500ms)"
                );
            }
        }

        // Loop-facing completion push (issue #84 Phase 2b follow-up): deliver the
        // result into the owning session's agent loop the same way a sub-agent
        // completion is delivered — pushed, not polled. Only when a sink is wired
        // AND the shell is session-tagged (untagged shells, e.g. from tests, have
        // no loop to notify). The sink hands off to a detached task, so this call
        // is cheap. It is best-effort and idempotent with the durable end-of-turn
        // suspend/poll backstop, which still runs.
        if owned {
            for handle in pump_handles.take().unwrap_or_default() {
                if let Err(error) = handle.join().await {
                    if let Some(scope) = LocalTaskResources::current() {
                        scope.record_unconfirmed(error.to_string());
                    }
                }
            }
        }
        if let (Some(sink), Some(session_id)) = (bash_completion_sink, session_id) {
            // Wait (bounded) for the pumps to reach EOF so the tail is complete;
            // the child's pipes close on exit, so this is the fast common case.
            for handle in pump_handles.take().unwrap_or_default() {
                let _ = timeout(Duration::from_secs(1), handle.join()).await;
            }
            let output_tail = output_tail(&output).await;
            sink.on_bash_completed(BashCompletionInfo {
                session_id,
                bash_id: bash_id_for_sink,
                command: command_for_sink,
                exit_code: exit_code_value,
                status: status_str.to_string(),
                output_tail,
            });
        }

        if polled.is_some() {
            let cancelled = initial_cancelled.load(Ordering::Acquire);
            if cancelled && status_str != "error" {
                // Notification is not proof; discard only after real cleanup.
                let _ = remove_shell(&session_id_for_gc);
            } else {
                if cancelled {
                    // Never include command text or captured output here.
                    warn!(bash_id = %session_id_for_gc, "Initial exec cleanup failed; terminal error retained for write_stdin until the existing cache TTL");
                }
                // Failed initial cleanup uses the same bounded terminal cache
                // as a delivered result, retaining only its display/result key.
                tokio::spawn(async move {
                    sleep(Duration::from_secs(COMPLETED_SESSION_TTL_SECS)).await;
                    let _ = remove_shell(&session_id_for_gc);
                });
            }
        } else if owned {
            // Resource finalization must not wait for a display-cache TTL.
            let _ = remove_shell(&session_id_for_gc);
        } else {
            sleep(Duration::from_secs(COMPLETED_SESSION_TTL_SECS)).await;
            let _ = remove_shell(&session_id_for_gc);
        }
    })
    .map_err(|error| error.to_string())?;
    Ok(())
}

async fn drain_polled_capture(
    pump_handles: &mut Option<Vec<ResourceTask<()>>>,
    state: &PolledShellState,
) {
    let drain = async {
        for handle in pump_handles.take().unwrap_or_default() {
            if let Err(error) = handle.join().await {
                state.record_error(error.to_string()).await;
                if let Some(scope) = LocalTaskResources::current() {
                    scope.record_unconfirmed(error.to_string());
                }
            }
        }
    };
    tokio::pin!(drain);
    if timeout(Duration::from_secs(2), drain.as_mut())
        .await
        .is_err()
    {
        state.record_error("Shell exited but output pipes stayed open for 2s; captured output is incomplete (background descendants may still hold the pipes)".into()).await;
        state.stop_capture();
        drain.await;
    }
}

/// Join the last [`COMPLETION_TAIL_LINES`] captured lines into a byte-bounded
/// tail for a completion push, keeping the most recent bytes (front-trimmed on a
/// char boundary) when over [`COMPLETION_TAIL_MAX_BYTES`].
async fn output_tail(output: &Arc<Mutex<Vec<String>>>) -> String {
    let buffer = output.lock().await;
    let start = buffer.len().saturating_sub(COMPLETION_TAIL_LINES);
    let joined = buffer[start..].join("\n");
    if joined.len() <= COMPLETION_TAIL_MAX_BYTES {
        return joined;
    }
    let mut cut = joined.len() - COMPLETION_TAIL_MAX_BYTES;
    while cut < joined.len() && !joined.is_char_boundary(cut) {
        cut += 1;
    }
    format!("…{}", &joined[cut..])
}

/// Adopt a child process that was spawned and partially drained by the
/// foreground streaming loop (auto-sync promotion, issue #84 phase 2d).
///
/// Builds a [`ShellSession`] seeded with the already-captured output lines so
/// they survive the hand-off and appear in subsequent `read_output_since`
/// calls, then spawns the same pump + completion-poll tasks as
/// [`spawn_background`] to keep draining the handed-over readers and eventually
/// emit `BashCompleted`. The poll/emit logic is shared via
/// [`spawn_completion_poll`] — it is never duplicated between the two entry
/// points.
#[allow(clippy::too_many_arguments)]
pub async fn adopt_running_child(
    child: Child,
    stdout_reader: impl tokio::io::AsyncRead + Unpin + Send + 'static,
    stderr_reader: impl tokio::io::AsyncRead + Unpin + Send + 'static,
    seeded_stdout_lines: Vec<String>,
    seeded_stderr_lines: Vec<String>,
    command: &str,
    session_id: Option<String>,
    environment: CommandEnvironmentDiagnostics,
    event_tx: Option<mpsc::Sender<AgentEvent>>,
    bash_completion_sink: Option<Arc<dyn BashCompletionSink>>,
) -> Result<Arc<ShellSession>, String> {
    if LocalTaskResources::current().is_some() {
        return Err(
            "local task cannot adopt a process without its original ownership handle".into(),
        );
    }
    adopt_managed_child(
        child.into(),
        stdout_reader,
        stderr_reader,
        seeded_stdout_lines,
        seeded_stderr_lines,
        command,
        session_id,
        environment,
        event_tx,
        bash_completion_sink,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn adopt_managed_child(
    child: ManagedBashChild,
    stdout_reader: impl tokio::io::AsyncRead + Unpin + Send + 'static,
    stderr_reader: impl tokio::io::AsyncRead + Unpin + Send + 'static,
    seeded_stdout_lines: Vec<String>,
    seeded_stderr_lines: Vec<String>,
    command: &str,
    session_id: Option<String>,
    environment: CommandEnvironmentDiagnostics,
    event_tx: Option<mpsc::Sender<AgentEvent>>,
    bash_completion_sink: Option<Arc<dyn BashCompletionSink>>,
) -> Result<Arc<ShellSession>, String> {
    let shell_id = uuid::Uuid::new_v4().to_string();
    let output = Arc::new(Mutex::new(Vec::new()));
    let base_index = Arc::new(Mutex::new(0usize));
    let running = Arc::new(AtomicBool::new(true));
    let exit_code = Arc::new(Mutex::new(None));
    let kill_notify = Arc::new(Notify::new());

    // Seed the output buffer with already-captured lines so they are not lost
    // across the foreground→background hand-off. Lines captured by the
    // foreground phase are pushed here; the pump tasks below will append any
    // subsequent output produced after promotion.
    for line in seeded_stdout_lines.iter().chain(seeded_stderr_lines.iter()) {
        push_line(&output, &base_index, line.clone()).await;
    }

    let session = Arc::new(ShellSession {
        id: shell_id.clone(),
        command: command.to_string(),
        session_id,
        environment,
        polled: None,
        resource_owner_id: None,
        initial_handoff: None,
        initial_cancelled: Arc::new(AtomicBool::new(false)),
        kill_notify: kill_notify.clone(),
        // The foreground streamer always spawns with Stdio::null() (bash.rs), so
        // a promoted shell has no stdin pipe — None preserves EOF-on-read.
        stdin: Arc::new(Mutex::new(None)),
        output: output.clone(),
        base_index: base_index.clone(),
        running: running.clone(),
        exit_code: exit_code.clone(),
    });

    // Spawn pump tasks to continue draining the handed-over readers. The
    // readers may still hold buffered data from the foreground phase — wrapping
    // them in a new BufReader (as pump_stream_lines does) reads through that
    // buffer first, so no data is lost or double-counted.
    let stdout_pump = {
        let output = output.clone();
        let base_index = base_index.clone();
        ResourceTask::spawn(async move {
            pump_stream_lines("stdout", stdout_reader, output, base_index).await;
        })
        .map_err(|error| error.to_string())?
    };
    let stderr_pump = {
        let output = output.clone();
        let base_index = base_index.clone();
        ResourceTask::spawn(async move {
            pump_stream_lines("stderr", stderr_reader, output, base_index).await;
        })
        .map_err(|error| error.to_string())?
    };

    // Publish the cache entry before a fast completion can remove it.
    sessions().insert(shell_id.clone(), session.clone());
    if let Err(error) = spawn_completion_poll(
        child,
        kill_notify,
        shell_id.clone(),
        command.to_string(),
        running,
        exit_code,
        output.clone(),
        session.session_id.clone(),
        event_tx,
        bash_completion_sink,
        vec![stdout_pump, stderr_pump],
        None,
        session.initial_cancelled.clone(),
        None,
        None,
    ) {
        sessions().remove(&shell_id);
        return Err(error);
    }
    Ok(session)
}

pub fn get_shell(id: &str) -> Option<Arc<ShellSession>> {
    sessions().get(id).map(|entry| entry.value().clone())
}

pub fn remove_shell(id: &str) -> Option<Arc<ShellSession>> {
    sessions().remove(id).map(|(_, value)| value)
}

/// Current pull-session handles whose terminal result has not been consumed.
///
/// Include exited sessions until their terminal result is collected, even if
/// a retained log keeps the handle readable. The exec-session capacity bounds this
/// snapshot; do not truncate it or infer process state from registry presence.
/// This observes the existing registry without reading output or advancing a
/// cursor, and intentionally excludes legacy Bash sessions.
pub fn uncollected_polled_shells_for_session(session_id: &str) -> Vec<String> {
    let mut ids = sessions()
        .iter()
        .filter(|entry| {
            entry.session_id.as_deref() == Some(session_id)
                && entry
                    .polled
                    .as_ref()
                    .is_some_and(|state| !state.terminal_collected())
        })
        .map(|entry| entry.id.clone())
        .collect::<Vec<_>>();
    ids.sort_unstable();
    ids
}

/// Returns the ids of background shells owned by `session_id` that are still
/// running (issue #84, phase 2a). Mirrors the sync `get_shell`/`remove_shell`
/// helpers over the global registry — not async because the registry is a sync
/// `DashMap` and `status()` is a sync read. A shell is included only when its
/// stored `session_id` equals `Some(session_id)` and `status()` is `"running"`,
/// so completed shells and shells belonging to another session (or none) are
/// excluded.
///
/// The result is a point-in-time snapshot: a returned shell may finish between
/// this call and the caller acting on its id, so callers must re-check liveness
/// (e.g. via `get_shell(id).status()`) before treating an id as still running.
pub fn running_shells_for_session(session_id: &str) -> Vec<String> {
    sessions()
        .iter()
        .filter(|entry| {
            entry
                .session_id
                .as_deref()
                .is_some_and(|sid| sid == session_id)
                && entry.polled.is_none()
                && entry.status() == "running"
        })
        .map(|entry| entry.id.clone())
        .collect()
}
