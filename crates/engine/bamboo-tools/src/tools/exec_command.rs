//! Yielding shell execution whose results are pulled through ordinary tools.
use async_trait::async_trait;
use bamboo_agent_core::{Tool, ToolCtx, ToolError, ToolOutcome, ToolResult};
use bamboo_domain::{BackgroundExecOutputPreview, BackgroundExecTerminalOutput};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::borrow::Cow;
use std::collections::VecDeque;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::{watch, Mutex, Notify, OwnedSemaphorePermit, Semaphore};
use tokio::time::{timeout_at, Duration, Instant};

pub use super::project_shell::ShellWorkspace;
use super::{bash_runtime, project_shell::ProjectShell, workspace_state};

mod assumption;
mod behavior;
mod course;
pub mod evaluation;
#[path = "exec_command_invocation.rs"]
mod invocation;
mod receipt_archive;
mod recovery;
mod scope;
pub use invocation::{
    BackgroundCommandInvocation, BACKGROUND_COMMAND_INVOCATION_KEY, BACKGROUND_COMMAND_SUMMARY_KEY,
};
pub use recovery::OutputRecovery;
pub use scope::ExecCommandScope;

const MAX_EXEC_SESSIONS: usize = 64;
const MAX_OUTPUT_LOGS: usize = 32;
const MAX_CAPTURE_BYTES: usize = 256 * 1024;
const BACKGROUND_PREVIEW_BYTES: usize = 8 * 1024;
const MAX_OUTPUT_TOKENS: usize = 8192;
const DEFAULT_OUTPUT_TOKENS: usize = 2000;
const MAX_COMMAND_BYTES: usize = 64 * 1024;
const BACKGROUND_EXEC_STOP_TIMEOUT: Duration = Duration::from_secs(15);
const QUIET_POLL_DIAGNOSIS_AFTER: Duration = Duration::from_secs(90);
const QUIET_POLL_DIAGNOSIS_READOUTS: usize = 6;
const QUIET_POLL_ADVISORY_POLLS: usize = 3;
const QUIET_POLL_ADVISORY: &str = "No new output after three consecutive empty polls for this session. Before polling again, assess whether changing the approach would complete the task more efficiently.";

#[derive(Debug, Clone)]
struct CapturedOutput {
    bytes: VecDeque<u8>,
    omitted_bytes: usize,
    retained_log: Option<RetainedOutputLog>,
    completion: Option<(&'static str, Option<i32>)>,
    cleanup_confirmed: bool,
    error: Option<String>,
    started_at: Instant,
    last_output_at: Instant,
    last_output_time: Option<DateTime<Utc>>,
    preview: VecDeque<u8>,
    preview_truncated: bool,
    background_observer: Option<(DateTime<Utc>, String)>,
    consecutive_empty_readouts: usize,
    // Raw readouts still drive diagnostics. A write_stdin call can take two
    // readouts before delivering its single result.
    consecutive_empty_polls: usize,
    pending_empty_poll: Option<Arc<str>>,
    last_quiet_wait_poll_count: usize,
}

impl Default for CapturedOutput {
    fn default() -> Self {
        let now = Instant::now();
        Self {
            bytes: VecDeque::new(),
            omitted_bytes: 0,
            retained_log: None,
            completion: None,
            cleanup_confirmed: false,
            error: None,
            started_at: now,
            last_output_at: now,
            last_output_time: None,
            preview: VecDeque::new(),
            preview_truncated: false,
            background_observer: None,
            consecutive_empty_readouts: 0,
            consecutive_empty_polls: 0,
            pending_empty_poll: None,
            last_quiet_wait_poll_count: 0,
        }
    }
}

impl CapturedOutput {
    fn background_preview(&self) -> BackgroundExecOutputPreview {
        let preview = capture_range(&self.preview, 0..self.preview.len());
        BackgroundExecOutputPreview {
            output: String::from_utf8_lossy(&preview).into_owned(),
            output_truncated: self.preview_truncated,
            last_output_at: self.last_output_time,
        }
    }

    fn terminal_output(&self) -> Option<BackgroundExecTerminalOutput> {
        let (_, exit_code) = self.completion?;
        Some(BackgroundExecTerminalOutput {
            preview: self.background_preview(),
            exit_code,
            error: self.error.clone(),
            confirmed_at: Utc::now(),
        })
    }

    fn reset_poll_advisory(&mut self) {
        self.consecutive_empty_polls = 0;
        self.pending_empty_poll = None;
        self.last_quiet_wait_poll_count = 0;
    }

    fn record_empty_poll(&mut self) -> Option<&'static str> {
        self.consecutive_empty_polls = self.consecutive_empty_polls.saturating_add(1);
        (self.consecutive_empty_polls == QUIET_POLL_ADVISORY_POLLS).then_some(QUIET_POLL_ADVISORY)
    }

    fn finish_pending_empty_poll(&mut self, call_id: &str) -> Option<&'static str> {
        if self.pending_empty_poll.as_deref() == Some(call_id) {
            self.pending_empty_poll = None;
            self.record_empty_poll()
        } else {
            None
        }
    }

    fn poll_advisory(&mut self, poll: EmptyPoll<'_>) -> Option<&'static str> {
        match poll {
            EmptyPoll::Deliver => {
                self.pending_empty_poll = None;
                self.record_empty_poll()
            }
            // A displaced or canceled call may have taken an internal
            // readout but cannot claim the newer call's result.
            EmptyPoll::Defer(call_id) => {
                self.pending_empty_poll = Some(Arc::clone(call_id));
                None
            }
            EmptyPoll::Continue(call_id) => self.finish_pending_empty_poll(call_id),
        }
    }
}

#[derive(Debug, Clone, Default)]
struct RetainedOutputLog {
    first_offset: u64,
    bytes: VecDeque<u8>,
}

impl RetainedOutputLog {
    fn append(&mut self, bytes: &[u8]) {
        self.first_offset += append_capture(&mut self.bytes, bytes, MAX_CAPTURE_BYTES) as u64;
    }

    fn range(&self, id: &str, next_offset: Option<u64>) -> OutputLogRange {
        OutputLogRange {
            session_id: id.to_owned(),
            start_offset: self.first_offset,
            end_offset: self.first_offset + self.bytes.len() as u64,
            next_offset,
        }
    }

    fn read(&self, offset: u64, max_output_tokens: Option<usize>) -> Result<String, ToolError> {
        let end_offset = self.first_offset + self.bytes.len() as u64;
        let start = offset
            .checked_sub(self.first_offset)
            .and_then(|index| usize::try_from(index).ok())
            .filter(|index| {
                *index <= self.bytes.len()
                    && !self.bytes.get(*index).is_some_and(is_utf8_continuation)
            })
            .ok_or_else(|| {
                ToolError::InvalidArguments(format!(
                    "output_offset must be a UTF-8 boundary within retained log offsets {}..={end_offset}",
                    self.first_offset
                ))
            })?;
        let budget = encoded_output_budget(max_output_tokens);
        // Encoding only adds bytes. Bound the range before joining the ring.
        let mut end = start.saturating_add(budget).min(self.bytes.len());
        while self.bytes.get(end).is_some_and(is_utf8_continuation) {
            end -= 1;
        }
        let window = capture_range(&self.bytes, start..end);
        let text = std::str::from_utf8(&window).expect("polled capture is normalized UTF-8");
        let end = json_output_prefix_end(text, budget);
        if end == 0 && start < self.bytes.len() {
            return Err(ToolError::InvalidArguments(
                "max_output_tokens cannot fit the next log character; increase it and retry the same output_offset".into(),
            ));
        }
        Ok(text[..end].to_owned())
    }
}

fn is_utf8_continuation(byte: &u8) -> bool {
    *byte & 0b1100_0000 == 0b1000_0000
}

fn append_capture(buffer: &mut VecDeque<u8>, bytes: &[u8], limit: usize) -> usize {
    let buffered = buffer.len();
    let mut excess = (buffered + bytes.len()).saturating_sub(limit);
    if excess > 0 {
        let byte_at = |index| {
            if index < buffered {
                buffer.get(index)
            } else {
                bytes.get(index - buffered)
            }
        };
        while byte_at(excess).is_some_and(is_utf8_continuation) {
            excess += 1;
        }
        buffer.drain(..excess.min(buffered));
    }
    buffer.extend(&bytes[excess.saturating_sub(buffered)..]);
    excess
}

fn capture_range(buffer: &VecDeque<u8>, range: Range<usize>) -> Cow<'_, [u8]> {
    let (head, tail) = buffer.as_slices();
    if range.end <= head.len() {
        Cow::Borrowed(&head[range])
    } else if range.start >= head.len() {
        Cow::Borrowed(&tail[range.start - head.len()..range.end - head.len()])
    } else {
        let mut bytes = Vec::with_capacity(range.len());
        bytes.extend_from_slice(&head[range.start..]);
        bytes.extend_from_slice(&tail[..range.end - head.len()]);
        Cow::Owned(bytes)
    }
}

#[derive(Clone, Copy)]
pub(super) enum EmptyPoll<'a> {
    Deliver,
    Defer(&'a Arc<str>),
    Continue(&'a str),
}

/// Owner-checked completion without the shell, its permits, or its output.
/// A registered observer can outlive collection of the terminal output.
#[derive(Debug, Default)]
pub struct ProcessObservation {
    exit: OnceLock<Option<i32>>,
    signal: Notify,
}

impl ProcessObservation {
    /// The final code is absent for a capture, cleanup or termination error.
    pub fn status(&self) -> (bool, Option<i32>) {
        match self.exit.get() {
            Some(code) => (true, *code),
            None => (false, None),
        }
    }

    pub async fn wait(&self) {
        let notified = self.signal.notified();
        tokio::pin!(notified);
        // Register before checking so an immediate exit cannot be missed.
        notified.as_mut().enable();
        if self.exit.get().is_none() {
            notified.await;
        }
    }
}

/// Per-handle pull cursor and bounded capture. Process ownership remains in
/// `ManagedBashChild`; this state can outlive a drained local resource scope.
#[derive(Debug)]
pub(crate) struct PolledShellState {
    command_id: Option<u64>,
    pub(crate) service: bool,
    output: Mutex<CapturedOutput>,
    verification: OnceLock<assumption::ledger::Probe>,
    behavior: OnceLock<behavior::Probe>,
    invocation: OnceLock<BackgroundCommandInvocation>,
    outputs: OnceLock<recovery::CommandOutputs>,
    completed: Arc<ProcessObservation>,
    terminal_delivery: OnceLock<(&'static str, Option<i32>)>,
    // A reaped parent may still have descendants holding its output pipes.
    // This observation does not publish a terminal capture result.
    process_exited: AtomicBool,
    background_monitor: AtomicBool,
    #[cfg(test)]
    fail_cleanup_after_reap: AtomicBool,
    capture_stop: watch::Sender<bool>,
    pub(crate) interaction: Mutex<()>,
    exec_permit: std::sync::Mutex<Option<OwnedSemaphorePermit>>,
    _log_permit: Option<OwnedSemaphorePermit>,
}

impl PolledShellState {
    #[cfg(test)]
    fn new() -> Result<Arc<Self>, ToolError> {
        Self::create(false, false)
    }

    fn create(retain_output: bool, service: bool) -> Result<Arc<Self>, ToolError> {
        // A short, host-local ordinal is easier to correlate across launches
        // than another UUID. Only the owner-bound session handle grants access.
        static NEXT_COMMAND: AtomicU64 = AtomicU64::new(1);
        static EXEC_CAPACITY: OnceLock<Arc<Semaphore>> = OnceLock::new();
        static LOG_CAPACITY: OnceLock<Arc<Semaphore>> = OnceLock::new();
        let permit = EXEC_CAPACITY
            .get_or_init(|| Arc::new(Semaphore::new(MAX_EXEC_SESSIONS)))
            .clone()
            .try_acquire_owned()
            .map_err(|_| ToolError::Execution("Exec session capacity exhausted; finish or stop an existing session before starting another command".into()))?;
        let log_permit = retain_output
            .then(|| {
                LOG_CAPACITY
                    .get_or_init(|| Arc::new(Semaphore::new(MAX_OUTPUT_LOGS)))
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| ToolError::Execution("Exec output log capacity exhausted; retry with retain_output=false or wait for a retained log to expire".into()))
            })
            .transpose()?;
        Ok(Arc::new(Self {
            command_id: ExecCommandScope::current()
                .map(|_| NEXT_COMMAND.fetch_add(1, Ordering::Relaxed)),
            service,
            output: Mutex::new(CapturedOutput {
                retained_log: retain_output.then(RetainedOutputLog::default),
                ..CapturedOutput::default()
            }),
            verification: OnceLock::new(),
            behavior: OnceLock::new(),
            invocation: OnceLock::new(),
            outputs: OnceLock::new(),
            completed: Arc::default(),
            terminal_delivery: OnceLock::new(),
            process_exited: AtomicBool::new(false),
            background_monitor: AtomicBool::new(false),
            #[cfg(test)]
            fail_cleanup_after_reap: AtomicBool::new(false),
            capture_stop: watch::channel(false).0,
            interaction: Mutex::new(()),
            exec_permit: std::sync::Mutex::new(Some(permit)),
            _log_permit: log_permit,
        }))
    }

    async fn push(&self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        let mut output = self.output.lock().await;
        output.last_output_at = Instant::now();
        output.last_output_time = Some(Utc::now());
        output.preview_truncated |=
            append_capture(&mut output.preview, bytes, BACKGROUND_PREVIEW_BYTES) > 0;
        output.consecutive_empty_readouts = 0;
        output.reset_poll_advisory();
        let excess = append_capture(&mut output.bytes, bytes, MAX_CAPTURE_BYTES);
        output.omitted_bytes = output.omitted_bytes.saturating_add(excess);
        if let Some(log) = output.retained_log.as_mut() {
            log.append(bytes);
        }
    }

    pub(super) fn terminal_collected(&self) -> bool {
        self.terminal_delivery.get().is_some()
    }

    pub(super) fn is_headless(&self) -> bool {
        self.command_id.is_some()
    }

    /// Called only after authorizing the owner. An unread terminal handle
    /// still competes with a running one for the model's intended target.
    pub(super) fn check_command(
        &self,
        owner: &str,
        command_id: Option<u64>,
        log_read: bool,
    ) -> Result<(), ToolError> {
        if command_id.is_some() && command_id != self.command_id {
            return Err(ToolError::InvalidArguments(
                "command_id does not match this session_id. Use both values from the same exec_command result. No input sent or output consumed.".into(),
            ));
        }
        if command_id.is_none()
            && self.command_id.is_some()
            && !log_read
            && bash_runtime::uncollected_polled_shells_for_session(owner).len() > 1
        {
            return Err(ToolError::InvalidArguments(
                "Multiple command results are outstanding. Choose the intended exec_command result and pass its command_id with its session_id. No input sent or output consumed.".into(),
            ));
        }
        Ok(())
    }

    fn record_behavior(&self, result: &mut ExecSessionResult) {
        let Some(scope) = ExecCommandScope::current() else {
            // A poll outside the invocation has already consumed bytes. No
            // later delivery can reconstruct a complete observation.
            if let Some(probe) = self.behavior.get() {
                probe.discard();
            }
            return;
        };
        let measurement = self.behavior.get().and_then(|p| p.receive(&scope, result));
        if result.session_id.is_none() {
            scope.record_behavior(result, measurement, self.outputs.get());
        }
    }

    fn finish_delivery(&self, result: &ExecSessionResult, id: &str) {
        if result.session_id.is_some() {
            return;
        }
        let _ = self
            .terminal_delivery
            .set((result.status, result.exit_code));
        if result.output_log.is_some() {
            // A collected log uses only the independent log capacity.
            self.exec_permit.lock().expect("exec permit lock").take();
        } else {
            bash_runtime::remove_shell(id);
        }
    }

    pub(crate) async fn record_error(&self, error: String) {
        self.output.lock().await.error.get_or_insert(error);
    }

    pub(crate) async fn record_cleanup_error(&self, error: String) {
        // A real wait/group-drain failure takes priority over an earlier
        // capture timeout so the retained continuation explains failed cleanup.
        self.output.lock().await.error = Some(error);
    }

    #[cfg(test)]
    pub(super) fn test_cleanup_after_reap(&self) -> std::io::Result<()> {
        if self.fail_cleanup_after_reap.swap(false, Ordering::AcqRel) {
            Err(std::io::Error::other("controlled post-reap cleanup error"))
        } else {
            Ok(())
        }
    }

    pub(crate) fn stop_capture(&self) {
        self.capture_stop.send_replace(true);
    }

    pub(crate) async fn finish(&self, status: &'static str, exit_code: Option<i32>) {
        // Checkpoint authorized outputs before releasing completion waiters.
        if let Some(outputs) = self.outputs.get() {
            outputs.checkpoint().await;
        }
        let mut output = self.output.lock().await;
        output.cleanup_confirmed = status != "error";
        let status = if output.error.is_some() {
            "error"
        } else {
            status
        };
        if let Some(probe) = self.verification.get() {
            probe.terminal(status, exit_code);
        }
        output.completion = Some((status, exit_code));
        let _ = self.completed.exit.set(if status == "completed" {
            exit_code
        } else {
            None
        });
        drop(output);
        self.completed.signal.notify_waiters();
    }

    pub(super) fn mark_process_exited(&self) {
        self.process_exited.store(true, Ordering::Release);
    }

    pub(super) fn process_exited(&self) -> bool {
        self.process_exited.load(Ordering::Acquire)
    }

    pub(super) async fn wait(&self, yield_time_ms: u64) {
        self.wait_until(Instant::now() + Duration::from_millis(yield_time_ms))
            .await;
    }

    pub(super) async fn wait_until(&self, deadline: Instant) {
        let _ = timeout_at(deadline, self.completed.wait()).await;
    }

    pub(crate) async fn is_complete(&self) -> bool {
        self.output.lock().await.completion.is_some()
    }

    pub(super) async fn reset_empty_readouts(&self) {
        self.output.lock().await.consecutive_empty_readouts = 0;
    }

    pub(super) async fn reset_poll_advisory(&self) {
        self.output.lock().await.reset_poll_advisory();
    }

    pub(super) async fn finish_empty_poll(&self, call_id: &str) -> Option<&'static str> {
        let mut output = self.output.lock().await;
        if self.process_exited() || output.error.is_some() || output.completion.is_some() {
            output.reset_poll_advisory();
            return None;
        }
        output.finish_pending_empty_poll(call_id)
    }

    #[cfg(test)]
    async fn take(&self, shell_id: &str, max_output_tokens: Option<usize>) -> ExecSessionResult {
        self.take_poll(shell_id, max_output_tokens, None).await
    }

    async fn take_poll(
        &self,
        shell_id: &str,
        max_output_tokens: Option<usize>,
        poll: Option<EmptyPoll<'_>>,
    ) -> ExecSessionResult {
        let mut output = self.output.lock().await;
        self.take_locked(&mut output, shell_id, max_output_tokens, poll)
    }

    fn take_locked(
        &self,
        output: &mut CapturedOutput,
        shell_id: &str,
        max_output_tokens: Option<usize>,
        poll: Option<EmptyPoll<'_>>,
    ) -> ExecSessionResult {
        let exit_observed = self.process_exited();
        // Count captured bytes, including bytes omitted by either cap, rather
        // than the rendered string. A tiny response cap can hide real output.
        let had_output = !output.bytes.is_empty() || output.omitted_bytes > 0;
        let advisory =
            if had_output || exit_observed || output.error.is_some() || output.completion.is_some()
            {
                output.reset_poll_advisory();
                None
            } else {
                poll.and_then(|poll| output.poll_advisory(poll))
            };
        let polling = output.completion.is_none().then(|| {
            output.consecutive_empty_readouts = if had_output {
                0
            } else {
                output.consecutive_empty_readouts.saturating_add(1)
            };
            let now = Instant::now();
            let idle = now.duration_since(output.last_output_at);
            ExecSessionProgress {
                terminal_result_ttl_ms: bash_runtime::COMPLETED_SESSION_TTL_SECS * 1000,
                state: if idle >= QUIET_POLL_DIAGNOSIS_AFTER
                    && output.consecutive_empty_readouts >= QUIET_POLL_DIAGNOSIS_READOUTS
                {
                    "needs_diagnosis"
                } else {
                    "waiting"
                },
                elapsed_ms: duration_ms(now.duration_since(output.started_at)),
                output_idle_ms: duration_ms(idle),
                consecutive_empty_readouts: output.consecutive_empty_readouts,
                exit_observed,
                advisory,
            }
        });
        let mut bytes = std::mem::take(&mut output.bytes);
        let decoded = String::from_utf8_lossy(bytes.make_contiguous());
        let end = json_output_prefix_end(&decoded, encoded_output_budget(max_output_tokens));
        let omitted = std::mem::take(&mut output.omitted_bytes)
            .saturating_add(decoded.len().saturating_sub(end));
        let (status, exit_code) = output.completion.unwrap_or(("running", None));
        ExecSessionResult {
            behavior: None,
            host_observation: None,
            host_measurements: None,
            candidate_update: None,
            verification: None,
            assumption_check: None,
            assumption_request: None,
            command_id: self.command_id,
            session_id: output.completion.is_none().then(|| shell_id.to_owned()),
            status,
            output: decoded[..end].to_owned(),
            exit_code,
            output_omitted_bytes: omitted,
            error: output.error.clone(),
            polling,
            output_log: output
                .retained_log
                .as_ref()
                .filter(|log| !log.bytes.is_empty())
                .map(|log| log.range(shell_id, None)),
        }
    }
}

fn encoded_output_budget(max_output_tokens: Option<usize>) -> usize {
    max_output_tokens
        .unwrap_or(DEFAULT_OUTPUT_TOKENS)
        .clamp(1, MAX_OUTPUT_TOKENS)
        * 4
}

/// A reserved, owner-checked observation of an existing exec command. It does
/// not own the process or advance its output cursor. At most one live monitor
/// can hold a command; dropping an unstarted or cancelled monitor releases it.
pub struct BackgroundExecJob {
    shell: Arc<bash_runtime::ShellSession>,
}

pub const WAIT_FOR_EXEC_DISPLAY: &str = "runtime_control:waiting_for_exec";

pub(super) fn owned_exec(owner: &str, handle: &str) -> Option<Arc<bash_runtime::ShellSession>> {
    owned_shell(owner, handle).filter(|shell| {
        shell
            .polled
            .as_ref()
            .is_some_and(|state| !state.terminal_collected())
    })
}

fn owned_shell(owner: &str, handle: &str) -> Option<Arc<bash_runtime::ShellSession>> {
    bash_runtime::get_shell(handle)
        .filter(|shell| shell.polled.is_some() && shell.session_id.as_deref() == Some(owner))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BackgroundExecStopOutcome {
    Stopped,
    NotFound,
    Unconfirmed,
}

/// Stop the exact command in the owner's registry and wait for its retained
/// process owner to certify cleanup. This leaves the captured output unread.
pub async fn stop_owned_background_exec(owner: &str, handle: &str) -> BackgroundExecStopOutcome {
    match stop_owned_background_exec_with_output(owner, handle).await {
        Ok(_) => BackgroundExecStopOutcome::Stopped,
        Err(outcome) => outcome,
    }
}

/// Confirm the physical Stop and keep its terminal output even if another
/// reader collects the ordinary cursor before the Stop receipt commits.
pub async fn stop_owned_background_exec_with_output(
    owner: &str,
    handle: &str,
) -> Result<BackgroundExecTerminalOutput, BackgroundExecStopOutcome> {
    use BackgroundExecStopOutcome::{NotFound, Unconfirmed};
    let Some(shell) = owned_exec(owner, handle) else {
        return Err(NotFound);
    };
    if !shell.request_owned_exec_stop() {
        return Err(Unconfirmed);
    }
    let state = shell.polled.as_ref().expect("validated exec capture");
    let deadline = Instant::now() + BACKGROUND_EXEC_STOP_TIMEOUT;
    timeout_at(deadline, async {
        state.wait_until(deadline).await;
        let output = state.output.lock().await;
        if !output.cleanup_confirmed {
            return None;
        }
        output.terminal_output()
    })
    .await
    .ok()
    .flatten()
    .ok_or(Unconfirmed)
}

pub(super) async fn read_retained_output(
    owner: &str,
    id: &str,
    command_id: Option<u64>,
    offset: u64,
    max_output_tokens: Option<usize>,
) -> Result<ToolOutcome, ToolError> {
    if receipt_archive::is_handle(id) {
        let scope = ExecCommandScope::current().ok_or_else(receipt_archive::missing)?;
        let receipt = scope.read_receipt(owner, id, command_id, offset, max_output_tokens)?;
        return Ok(result_outcome(&receipt));
    }
    let shell = owned_shell(owner, id).ok_or_else(|| {
        ToolError::Execution("Exec log not found or not owned by this session".into())
    })?;
    let state = shell.polled.as_ref().expect("validated exec session");
    state.check_command(owner, command_id, true)?;
    let output = state.output.lock().await;
    let log = output.retained_log.as_ref().ok_or_else(|| {
        ToolError::Execution("This command was not started with retain_output=true".into())
    })?;
    let page = log.read(offset, max_output_tokens)?;
    let next_offset = offset + page.len() as u64;
    // The initial handoff can deliver a reaped exit before the capture task
    // records completion. An immediate log read must keep that terminal truth.
    let (status, exit_code) = output
        .completion
        .or_else(|| state.terminal_delivery.get().copied())
        .unwrap_or(("running", None));
    Ok(result_outcome(&ExecSessionResult {
        behavior: None,
        host_observation: None,
        host_measurements: None,
        candidate_update: None,
        verification: None,
        assumption_check: None,
        assumption_request: None,
        command_id: state.command_id,
        session_id: None,
        status,
        output: page,
        exit_code,
        output_omitted_bytes: 0,
        error: output.error.clone(),
        polling: None,
        output_log: Some(log.range(id, Some(next_offset))),
    }))
}

/// Bind to the authorized process before returning control to its owner.
/// New observations still require an uncollected, noninteractive handle.
pub fn observe_process(owner: &str, handle: &str) -> Option<Arc<ProcessObservation>> {
    let shell = owned_exec(owner, handle).filter(|s| s.stdin_is_known_closed())?;
    Some(shell.polled.as_ref()?.completed.clone())
}

/// Read the exact owning process without consuming its output cursor.
pub async fn condition_status(owner: &str, handle: &str) -> Option<(bool, Option<i32>)> {
    Some(observe_process(owner, handle)?.status())
}

/// Wait for the owned process to finish without consuming its output.
/// Callers always re-observe after a hint and retain a bounded fallback.
pub async fn process_hint(owner: &str, handle: &str) {
    let Some(process) = observe_process(owner, handle) else {
        return std::future::pending().await;
    };
    process.wait().await;
}

/// None leaves non-exec targets to the caller's ordinary dispatch.
pub async fn exec_wait_target(owner: &str, handle: &str) -> Option<bool> {
    let shell = owned_exec(owner, handle)?;
    Some(!shell.stdin_is_open().await)
}

/// Recommend a wait only while an owned command is still running. Unread
/// terminal output remains available through the normal pull-session cursor.
pub fn exec_wait_target_is_ready(owner: &str, handle: &str) -> bool {
    owned_exec(owner, handle).is_some_and(|shell| {
        shell.status() == "running"
            && shell.stdin_is_known_closed()
            && shell.polled.as_ref().is_some_and(|capture| {
                !capture.process_exited()
                    && !capture.background_monitor.load(Ordering::Acquire)
                    && capture
                        .output
                        .try_lock()
                        .is_ok_and(|output| output.completion.is_none())
            })
    })
}

/// Reading the preview does not advance the tool's ordinary output cursor.
#[derive(Debug)]
pub struct BackgroundExecObservation {
    pub status: &'static str,
    pub exit_code: Option<i32>,
    pub preview: BackgroundExecOutputPreview,
    pub error: Option<String>,
}

pub async fn observe_background_exec(
    owner: &str,
    birth: DateTime<Utc>,
    run_id: &str,
    handle: &str,
) -> Option<BackgroundExecObservation> {
    let shell = owned_shell(owner, handle)?;
    let state = shell.polled.as_ref()?;
    let output = state.output.lock().await;
    let (bound_birth, bound_run) = output.background_observer.as_ref()?;
    if *bound_birth != birth || bound_run != run_id {
        return None;
    }
    let (status, exit_code) = output.completion.unwrap_or((
        if state.process_exited() {
            "finishing"
        } else {
            "running"
        },
        None,
    ));
    Some(BackgroundExecObservation {
        status,
        exit_code,
        preview: output.background_preview(),
        error: output.error.clone(),
    })
}

impl BackgroundExecJob {
    pub fn invocation(&self) -> Option<&BackgroundCommandInvocation> {
        self.shell.polled.as_ref()?.invocation.get()
    }

    pub async fn bind_observation(&self, birth: DateTime<Utc>, run_id: &str) {
        let state = self.shell.polled.as_ref().expect("validated exec capture");
        state.output.lock().await.background_observer = Some((birth, run_id.to_owned()));
    }

    pub fn id(&self) -> &str {
        &self.shell.id
    }

    pub fn session_id(&self) -> &str {
        self.shell.session_id.as_deref().expect("validated owner")
    }

    pub async fn terminal_output(&self) -> Option<BackgroundExecTerminalOutput> {
        let state = self.shell.polled.as_ref().expect("validated exec capture");
        state.output.lock().await.terminal_output()
    }

    /// Check terminal containment cleanup without signaling or reading output.
    pub async fn stop_confirmed(&self) -> bool {
        let state = self.shell.polled.as_ref().expect("validated exec capture");
        let cleanup_confirmed = state.output.lock().await.cleanup_confirmed;
        cleanup_confirmed
            && self
                .shell
                .initial_handoff
                .as_ref()
                .is_none_or(|owner| owner.delivered_stop_confirmed())
    }

    /// Wait for the same fully drained terminal capture used by write_stdin.
    /// The bounded snapshot leaves the ordinary pull result and TTL untouched.
    pub async fn completion(&self) -> bamboo_agent_core::BashCompletionInfo {
        let state = self.shell.polled.as_ref().expect("validated exec capture");
        loop {
            state.wait(30_000).await;
            let output = state.output.lock().await;
            if output.completion.is_none() {
                continue;
            }
            let mut snapshot = output.clone();
            drop(output);
            let result = state.take_locked(&mut snapshot, &self.shell.id, Some(1024), None);
            return bamboo_agent_core::BashCompletionInfo {
                session_id: self.session_id().to_owned(),
                bash_id: self.id().to_owned(),
                command: self.shell.command.clone(),
                exit_code: result.exit_code,
                status: result.status.to_owned(),
                output_tail: serde_json::to_string(&result).expect("exec result is serializable"),
            };
        }
    }
}

impl Drop for BackgroundExecJob {
    fn drop(&mut self) {
        self.shell
            .polled
            .as_ref()
            .expect("validated exec capture")
            .background_monitor
            .store(false, Ordering::Release);
    }
}

/// Reserve only an exact handle from this owner's pull-session registry.
/// Legacy Bash shells and another owner's handles cannot be handed off.
pub fn reserve_background_job(owner: &str, handle: &str) -> Option<BackgroundExecJob> {
    let shell = owned_exec(owner, handle)?;
    shell
        .polled
        .as_ref()?
        .background_monitor
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .ok()?;
    Some(BackgroundExecJob { shell })
}

/// Reserve a same-run wait only after the model has received the quiet
/// advisory and followed it with another empty poll of this owned command.
/// Each wait needs a newly delivered empty poll, including after a wait ceiling.
pub async fn reserve_quiet_exec_job(owner: &str, handle: &str) -> Option<BackgroundExecJob> {
    let job = reserve_background_job(owner, handle)?;
    if job.shell.stdin_is_open().await {
        return None;
    }
    let state = job.shell.polled.as_ref().expect("validated exec capture");
    let mut output = state.output.lock().await;
    let poll_count = output.consecutive_empty_polls;
    let new_output = !output.bytes.is_empty() || output.omitted_bytes > 0;
    if poll_count <= QUIET_POLL_ADVISORY_POLLS
        || poll_count <= output.last_quiet_wait_poll_count
        || (output.completion.is_none() && new_output)
    {
        return None;
    }
    output.last_quiet_wait_poll_count = poll_count;
    drop(output);
    Some(job)
}

/// Bound the serialized `output` string, including its JSON quotes and escapes.
/// Protocol fields such as status and session_id remain outside this body budget.
fn json_output_prefix_end(output: &str, budget: usize) -> usize {
    let mut encoded_bytes = 2; // The surrounding JSON string quotes.
    let mut end = 0;
    for (offset, character) in output.char_indices() {
        // Match serde_json's string escaping without allocating an encoded copy.
        let character_bytes = match character {
            '"' | '\\' | '\n' | '\r' | '\t' | '\u{8}' | '\u{c}' => 2,
            '\u{0}'..='\u{1f}' => 6,
            _ => character.len_utf8(),
        };
        if encoded_bytes + character_bytes > budget {
            break;
        }
        encoded_bytes += character_bytes;
        end = offset + character.len_utf8();
    }
    end
}

/// Fixed-size reads capture prompts without a newline and keep an unterminated
/// line from growing a BufReader allocation without a bound.
pub(crate) async fn pump_polled_stream(
    mut reader: impl AsyncRead + Unpin,
    state: Arc<PolledShellState>,
) {
    let mut buffer = [0; 8192];
    let mut pending = Vec::new();
    let mut stop = state.capture_stop.subscribe();
    loop {
        let stopped = *stop.borrow();
        if stopped {
            if !pending.is_empty() {
                state
                    .push(String::from_utf8_lossy(&pending).as_bytes())
                    .await;
            }
            break;
        }
        let read = tokio::select! {
            biased;
            _ = stop.changed() => continue,
            result = reader.read(&mut buffer) => result,
        };
        match read {
            Ok(0) => {
                if !pending.is_empty() {
                    state
                        .push(String::from_utf8_lossy(&pending).as_bytes())
                        .await;
                }
                break;
            }
            Ok(count) => {
                pending.extend_from_slice(&buffer[..count]);
                let mut consumed = 0;
                let mut decoded = String::new();
                while consumed < pending.len() {
                    match std::str::from_utf8(&pending[consumed..]) {
                        Ok(text) => {
                            decoded.push_str(text);
                            consumed = pending.len();
                        }
                        Err(error) => {
                            let valid_end = consumed + error.valid_up_to();
                            decoded.push_str(
                                std::str::from_utf8(&pending[consumed..valid_end]).unwrap(),
                            );
                            consumed = valid_end;
                            if let Some(invalid_len) = error.error_len() {
                                decoded.push('\u{fffd}');
                                consumed += invalid_len;
                            } else {
                                break;
                            }
                        }
                    }
                }
                pending.drain(..consumed);
                state.push(decoded.as_bytes()).await;
            }
            Err(error) => {
                state
                    .record_error(format!("Shell output read failed: {error}"))
                    .await;
                break;
            }
        }
    }
}

#[derive(Debug, Serialize)]
struct ExecSessionResult {
    #[serde(skip_serializing_if = "Option::is_none")]
    behavior: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    host_observation: Option<assumption::ledger::Observation>,
    #[serde(skip_serializing_if = "Option::is_none")]
    candidate_update: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    host_measurements: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    verification: Option<assumption::ledger::Evidence>,
    #[serde(skip_serializing_if = "Option::is_none")]
    assumption_check: Option<assumption::Check>,
    #[serde(skip_serializing_if = "Option::is_none")]
    assumption_request: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    command_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<String>,
    status: &'static str,
    output: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    exit_code: Option<i32>,
    #[serde(skip_serializing_if = "is_zero")]
    output_omitted_bytes: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    polling: Option<ExecSessionProgress>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_log: Option<OutputLogRange>,
}

#[derive(Debug, Serialize)]
struct OutputLogRange {
    session_id: String,
    start_offset: u64,
    end_offset: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_offset: Option<u64>,
}

/// Capture observations, never a liveness probe or evidence of a hung process.
#[derive(Debug, Serialize)]
struct ExecSessionProgress {
    terminal_result_ttl_ms: u64,
    state: &'static str,
    elapsed_ms: u64,
    output_idle_ms: u64,
    consecutive_empty_readouts: usize,
    // False means no exit has been observed, not that liveness was verified.
    exit_observed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    advisory: Option<&'static str>,
}

fn duration_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn is_zero(value: &usize) -> bool {
    *value == 0
}

pub(crate) fn yield_duration(requested: Option<u64>) -> u64 {
    requested.unwrap_or(10_000).clamp(250, 30_000)
}

pub(crate) fn owner_session(ctx: &ToolCtx) -> Result<&str, ToolError> {
    ctx.session_id().filter(|id| !id.is_empty()).ok_or_else(|| {
        ToolError::InvalidArguments("Exec sessions require an owning session".into())
    })
}

pub(super) async fn poll_result(
    shell: &bash_runtime::ShellSession,
    yield_time_ms: u64,
    max_output_tokens: Option<usize>,
    empty_poll: Option<EmptyPoll<'_>>,
) -> ToolOutcome {
    let state = shell.polled.as_ref().expect("validated exec session");
    shell.wait_for_polled_output(yield_time_ms).await;
    let mut result = state
        .take_poll(&shell.id, max_output_tokens, empty_poll)
        .await;
    if result.session_id.is_none() {
        if let Some(outputs) = state.outputs.get() {
            outputs.take_notice(&mut result);
        }
    }
    state.record_behavior(&mut result);
    state.finish_delivery(&result, &shell.id);
    result_outcome(&result)
}

fn result_outcome(result: &ExecSessionResult) -> ToolOutcome {
    ToolOutcome::Completed(ToolResult {
        // A command's nonzero exit is an observed outcome, not tool transport
        // failure. Models inspect exit_code/status to decide their next step.
        success: true,
        result: serde_json::to_string(result).expect("exec result is serializable"),
        display_preference: Some("Collapsible".into()),
        images: Vec::new(),
    })
}

/// Exists only during the first invocation. The completion owner, not Drop,
/// performs and certifies cleanup before discarding an unpublished entry.
struct InitialDelivery<'a> {
    shell: &'a bash_runtime::ShellSession,
    delivered: bool,
}

impl Drop for InitialDelivery<'_> {
    fn drop(&mut self) {
        if !self.delivered {
            self.shell.cancel_initial();
        }
    }
}

async fn poll_initial_result(
    shell: &bash_runtime::ShellSession,
    yield_time_ms: u64,
    max_output_tokens: Option<usize>,
) -> Result<ExecSessionResult, ToolError> {
    let mut delivery = InitialDelivery {
        shell,
        delivered: false,
    };
    if let Some(owner) = &shell.initial_handoff {
        // The initial handoff is used only outside a LocalTaskResources scope.
        let state = shell.polled.as_ref().expect("validated initial exec");
        tokio::select! {
            _ = state.wait(yield_time_ms) => {},
            _ = owner.capture_ready() => {},
        }
    } else {
        shell.wait_for_polled_output(yield_time_ms).await;
    }
    let result = take_initial_result(shell, max_output_tokens, &mut delivery, || {}).await?;
    let state = shell.polled.as_ref().expect("validated initial exec");
    // Initial handoff can publish a reaped exit before the capture task
    // commits completion. Give the journal time to persist this revision
    // before a subsequent command is allowed to replace it.
    if result.session_id.is_none() && state.outputs.get().is_some() {
        state.wait(2_000).await;
    }
    state.finish_delivery(&result, &shell.id);
    Ok(result)
}

/// The last await acquires capture, then ownership and its one output snapshot
/// commit synchronously under that same lock. A writer cannot finish draining
/// between a stale snapshot and terminal delivery. The observer is a private
/// scheduling seam; it does not supply ownership readiness or an exit status.
async fn take_initial_result(
    shell: &bash_runtime::ShellSession,
    max_output_tokens: Option<usize>,
    delivery: &mut InitialDelivery<'_>,
    before_commit: impl FnOnce(),
) -> Result<ExecSessionResult, ToolError> {
    let state = shell.polled.as_ref().expect("validated initial exec");
    let mut output = state.output.lock().await;
    before_commit();
    // Delivery errors must leave the output cursor untouched for cleanup.
    let terminal = shell.deliver_initial().map_err(ToolError::Execution)?;
    let mut result = state.take_locked(&mut output, &shell.id, max_output_tokens, None);
    if let Some(status) = terminal {
        result.session_id = None;
        result.polling = None;
        result.exit_code = status.code();
        result.status = if result.error.is_some() {
            "error"
        } else if status.code().is_none() {
            "killed"
        } else {
            "completed"
        };
    } else if shell.initial_handoff.is_some() {
        // A not-yet-drained initial owner still has a retrievable result handle.
        result.session_id = Some(shell.id.clone());
        result.status = "running";
        result.exit_code = None;
    }
    delivery.delivered = true;
    drop(output);
    Ok(result)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecCommandArgs {
    intent: Option<course::Intent>,
    adapt: Option<course::Adapt>,
    acceptance: Option<behavior::Declaration>,
    assumption: Option<assumption::Decision>,
    cmd: String,
    #[serde(default)]
    service: bool,
    workdir: Option<String>,
    yield_time_ms: Option<u64>,
    max_output_tokens: Option<usize>,
    #[serde(default)]
    interactive: bool,
    #[serde(default)]
    retain_output: bool,
}

fn resolve_cwd(owner: &str, workdir: Option<&str>) -> Result<PathBuf, ToolError> {
    resolve_workspace_cwd(
        &workspace_state::workspace_or_process_cwd(Some(owner)),
        workdir,
    )
}

impl ShellWorkspace {
    /// Resolve an explicit workdir with the same rules as native execution.
    /// Observers supply the bound workspace and never fall back to process cwd.
    pub fn resolve_directory(workspace: &Path, workdir: &str) -> Option<PathBuf> {
        resolve_workspace_cwd(workspace, Some(workdir)).ok()
    }
}

fn resolve_workspace_cwd(workspace: &Path, workdir: Option<&str>) -> Result<PathBuf, ToolError> {
    let workspace = workspace.canonicalize().map_err(|error| {
        ToolError::InvalidArguments(format!(
            "Invalid session workspace '{}': {error}",
            workspace.display()
        ))
    })?;
    let requested = match workdir {
        Some(value) if value.trim().is_empty() => {
            return Err(ToolError::InvalidArguments(
                "'workdir' cannot be empty".into(),
            ));
        }
        Some(value) => Path::new(value.trim()).to_path_buf(),
        None => workspace.clone(),
    };
    let resolved = if requested.is_absolute() {
        requested
    } else {
        workspace.join(requested)
    };
    let canonical = resolved.canonicalize().map_err(|error| {
        ToolError::InvalidArguments(format!("Invalid workdir '{}': {error}", resolved.display()))
    })?;
    if !canonical.is_dir() {
        return Err(ToolError::InvalidArguments(
            "workdir must be a directory".into(),
        ));
    }
    if !canonical.starts_with(&workspace) {
        return Err(ToolError::InvalidArguments(
            "workdir must stay within the current session workspace".into(),
        ));
    }
    Ok(canonical)
}

/// Scheduling hint only. The ordinary mutating classification, admission,
/// permission checks, command accounting and launch path still apply.
pub fn independent_observation(arguments: &str) -> bool {
    observation_access(arguments).is_some()
}

pub fn observation_access(arguments: &str) -> Option<crate::parallel::Access> {
    if !cfg!(unix) || evaluation::enabled() || !matches!(ProjectShell::from_host(None), Ok(None)) {
        return None;
    }
    let Ok(args) = serde_json::from_str::<ExecCommandArgs>(arguments) else {
        return None;
    };
    (!args.interactive
        && !args.service
        && !args.retain_output
        && args.intent.is_none()
        && args.adapt.is_none()
        && args.acceptance.is_none()
        && args.assumption.is_none()
        && args.cmd.len() <= MAX_COMMAND_BYTES
        && literal_observation(&args.cmd))
    .then(|| match args.cmd.split_ascii_whitespace().next() {
        Some(
            "/bin/sleep" | "/usr/bin/sleep" | "/bin/pwd" | "/usr/bin/whoami" | "/usr/bin/uname"
            | "/bin/uname",
        ) => crate::parallel::Access::Independent,
        _ => crate::parallel::Access::WorkspaceRead,
    })
}

// Only fixed system utilities with literal operands. Never infer independence
// from a basename, a permission allow rule or a shell pipeline.
fn literal_observation(cmd: &str) -> bool {
    if !cmd
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b" /._-".contains(&b))
    {
        return false;
    }
    let mut words = cmd.split_ascii_whitespace();
    match words.next() {
        Some("/bin/pwd" | "/usr/bin/whoami" | "/usr/bin/uname" | "/bin/uname") => {
            words.next().is_none()
        }
        Some("/bin/sleep" | "/usr/bin/sleep") => {
            words.next().is_some_and(|n| {
                n.bytes().all(|b| b.is_ascii_digit() || b == b'.')
                    && n.parse::<f64>().is_ok_and(|v| v.is_finite())
            }) && words.next().is_none()
        }
        Some("/bin/ls" | "/usr/bin/ls") => words.all(|w| {
            !w.starts_with('-') || (w.len() > 1 && w[1..].bytes().all(|b| b"laAdh1".contains(&b)))
        }),
        // Reading file contents could consume a FIFO or shared device.
        // Restrict file operands to metadata queries.
        Some("/usr/bin/stat" | "/usr/bin/readlink" | "/bin/readlink") => {
            words.next().is_some_and(|w| !w.starts_with('-')) && words.all(|w| !w.starts_with('-'))
        }
        _ => false,
    }
}

#[cfg(test)]
#[test]
fn observation_scheduling_is_narrow_and_never_grants_read_only_authority() {
    for command in [
        "/bin/pwd",
        "/bin/sleep 0.2",
        "/bin/ls -la src",
        "/usr/bin/stat Cargo.toml",
        "/usr/bin/readlink a",
    ] {
        assert!(literal_observation(command), "{command}");
        let args = json!({"cmd":command});
        assert_eq!(
            ExecCommandTool.classify(&args),
            bamboo_agent_core::ToolClass::MUTATING_SERIAL
        );
    }
    for command in [
        "sleep 1",
        "./cat a",
        "/bin/cat -",
        "/bin/cat a b",
        "/usr/bin/wc input.pipe",
        "/usr/bin/stat -f file",
        "/bin/ls --recursive",
        "/bin/cat a > b",
        "/bin/ls; touch x",
        "/bin/ls | sh",
        "/bin/ls $(pwd)",
        "/bin/ls *",
        "/bin/ls\n/bin/pwd",
        "/bin/sleep 1 &",
        "/bin/sleep 0.1 0.2",
        "/usr/bin/tail -f log",
        "git status",
        "mcp call a",
    ] {
        assert!(!literal_observation(command), "{command}");
    }
    for key in [
        "interactive",
        "retain_output",
        "service",
        "unknown",
        "intent",
        "acceptance",
        "assumption",
        "adapt",
    ] {
        let mut args = json!({"cmd":"/bin/pwd"});
        args[key] = json!(true);
        assert!(!independent_observation(&args.to_string()));
    }
}

#[derive(Default)]
pub struct ExecCommandTool;

impl ExecCommandTool {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl Tool for ExecCommandTool {
    fn name(&self) -> &str {
        "exec_command"
    }

    fn description(&self) -> &str {
        "Run a shell command and wait up to yield_time_ms. \
         Group related commands with a known order and a shared working directory in one exec_command call. \
         Set the shared directory with workdir and use && in cmd when the next step requires the previous one to succeed. \
         Send independent checks as separate tool calls in the same response. \
         Inspect a result before choosing any command that depends on it. \
         Keep builds and tests you need to verify attached to this call. \
         A running command returns a session_id. An ordinary Root with SubAgent can wait for a non-interactive command using intent=wait and that exact session_id. Use write_stdin for interactive input or output and exit status when needed. After an admitted background wait the Host returns the result automatically. Do not poll a quiet handle repeatedly. \
         Preserve the command's own exit status when piping test output. \
         interactive=true keeps a stdin pipe open for input. Output is bounded and reports omitted bytes. Set retain_output=true when you need to inspect a long log after the run."
    }

    fn parameters_schema(&self) -> serde_json::Value {
        json!({"type":"object","properties":{
            "cmd":{"type":"string","description":"Shell command to execute"},
            "workdir":{"type":"string","description":"Working directory within the current session workspace, relative or absolute; paths and symlinks outside the workspace are rejected"},
            "yield_time_ms":{"type":"integer","description":"Wait before yielding a running session; default 10000, clamped to 250..30000 ms"},
            "max_output_tokens":{"type":"integer","description":"Output string budget, default 2000 and capped at 8192; estimated as four JSON-encoded bytes per token, including string quotes and escapes. Status/session/exit metadata is additional"},
            "interactive":{"type":"boolean","description":"Keep stdin open for write_stdin using a pipe. Default false sends EOF immediately."},
            "retain_output":{"type":"boolean","description":"Keep the last 256 KiB of normalized output in memory for offset reads by write_stdin. The receipt reports the range in output_log. At most 32 retained logs per host, expiring five minutes after completion or when the host restarts. Default false."}
        },"required":["cmd"],"additionalProperties":false})
    }

    async fn invoke(
        &self,
        args: serde_json::Value,
        ctx: ToolCtx,
    ) -> Result<ToolOutcome, ToolError> {
        let policy = ProjectShell::from_host(ctx.session_id())?;
        // Serde can decode structs from positional arrays. This API requires named fields.
        if !args.is_object()
            || ["assumption", "acceptance", "intent", "adapt"]
                .iter()
                .any(|k| args.get(*k).is_some_and(|v| !v.is_object()))
        {
            return Err(ToolError::InvalidArguments(
                "exec_command arguments, assumption and acceptance must be objects. intent and adapt also require named fields.".into(),
            ));
        }
        let mut parsed: ExecCommandArgs = serde_json::from_value(args).map_err(|error| {
            ToolError::InvalidArguments(format!("Invalid exec_command args: {error}"))
        })?;
        let owner = owner_session(&ctx)?;
        if parsed.cmd.trim().is_empty() || parsed.cmd.len() > MAX_COMMAND_BYTES {
            return Err(ToolError::InvalidArguments(
                "cmd must be nonempty and at most 65536 bytes".into(),
            ));
        }
        if let Some(assumption::Decision::Predict(prediction)) = &parsed.assumption {
            prediction.validate(parsed.interactive || parsed.service)?;
        }
        // A model may disregard a required property in the request schema.
        // Check the actual root call before resolving or launching any process.
        let scope = ExecCommandScope::current();
        // The same wire schema describes services and interactive calls.
        // Only foreground deliveries participate in the route.
        let tracked =
            policy.is_none() && scope.as_ref().is_some_and(|s| s.tracks_candidates(owner));
        if !tracked
            && matches!(&parsed.assumption, Some(assumption::Decision::Predict(p)) if p.candidate_id.is_some())
        {
            return Err(ToolError::InvalidArguments(
                "candidate_id requires a tracked headless root".into(),
            ));
        }
        if !tracked && (parsed.intent.is_some() || parsed.adapt.is_some()) {
            return Err(ToolError::InvalidArguments(
                "intent and adapt require a tracked headless root".into(),
            ));
        }
        if !parsed.interactive && !parsed.service {
            if let Some(scope) = &scope {
                scope.admit_decision(owner, &parsed, tracked)?;
            }
        }
        let cwd = match &policy {
            Some(policy) => resolve_workspace_cwd(&policy.root, parsed.workdir.as_deref())?,
            None if evaluation::enabled() => resolve_cwd(owner, parsed.workdir.as_deref())
                .map_err(|_| ToolError::InvalidArguments("Invalid evaluation workdir".into()))?,
            None => resolve_cwd(owner, parsed.workdir.as_deref())?,
        };
        let behavior = if let Some(plan) = parsed.acceptance.take() {
            let scope=ExecCommandScope::current().filter(|s| s.tracks_candidates(owner) && policy.is_none()
                && !parsed.interactive && !parsed.service
                && !matches!(parsed.assumption,Some(assumption::Decision::Predict(_))))
                .ok_or_else(||ToolError::InvalidArguments("acceptance requires candidate tracking and a separate headless root foreground command without a prediction".into()))?;
            Some(plan.prepare(&scope, &cwd, &parsed.cmd)?)
        } else {
            None
        };
        let state = PolledShellState::create(parsed.retain_output, parsed.service)?;
        if let Some(probe) = behavior {
            let _ = state.behavior.set(probe);
        }
        let workspace = policy
            .as_ref()
            .map(|policy| policy.root.clone())
            .or_else(|| workspace_state::peek_workspace(owner));
        let invocation = BackgroundCommandInvocation::capture(&parsed.cmd, &cwd, workspace).await;
        let _ = state.invocation.set(invocation);
        let reviewing = !parsed.interactive
            && !parsed.service
            && ExecCommandScope::current().is_some_and(|s| s.can_review(owner));
        if policy.is_none() {
            let observer = state.command_id.filter(|_| reviewing);
            let selection = state.behavior.get().and_then(behavior::Probe::selection);
            if let Some(outputs) =
                recovery::CommandOutputs::prepare(&parsed.cmd, &cwd, observer, selection).await
            {
                let _ = state.outputs.set(outputs);
            }
        }
        // Bind a prospective observation to this launch. The scope commits
        // only delivered commands, even if the process finishes synchronously.
        if reviewing {
            let forecast = match &parsed.assumption {
                Some(assumption::Decision::Predict(p)) => Some(p),
                _ => None,
            };
            if let Some(probe) = state
                .command_id
                .and_then(|id| assumption::ledger::Probe::new(id, &parsed.cmd, forecast))
            {
                let _ = state.verification.set(probe);
            }
        }
        let shell = bash_runtime::spawn_polled(
            &parsed.cmd,
            &cwd,
            None,
            owner.to_owned(),
            parsed.interactive,
            state,
            policy,
        )
        .await
        .map_err(ToolError::Execution)?;
        let mut result = poll_initial_result(
            &shell,
            yield_duration(parsed.yield_time_ms),
            parsed.max_output_tokens,
        )
        .await?;
        if !parsed.interactive && !parsed.service {
            if let Some(assumption::Decision::Predict(p)) = &parsed.assumption {
                result.assumption_check = Some(match p.candidate_id {
                    Some(id) => p.observe_candidate(
                        &result,
                        shell
                            .polled
                            .as_ref()
                            .and_then(|s| s.outputs.get()?.measure(id)),
                    ),
                    None => p.observe(&parsed.cmd, &result),
                });
            }
            if let Some(scope) = ExecCommandScope::current() {
                let probe = shell.polled.as_ref().and_then(|s| s.verification.get());
                let outputs = shell.polled.as_ref().and_then(|s| s.outputs.get());
                if result.session_id.is_none() {
                    if let Some(outputs) = outputs {
                        outputs.take_notice(&mut result);
                    }
                }
                if let Some(state) = &shell.polled {
                    state.record_behavior(&mut result);
                }
                scope.record_observation(owner, &mut result, probe, &parsed, outputs);
            }
        }
        Ok(result_outcome(&result))
    }
}

#[cfg(test)]
#[path = "exec_sessions_tests.rs"]
mod tests;

#[cfg(all(test, unix))]
#[path = "initial_exec_cleanup_tests.rs"]
mod initial_cleanup_tests;

#[cfg(test)]
#[path = "background_exec_tests.rs"]
mod background_tests;
