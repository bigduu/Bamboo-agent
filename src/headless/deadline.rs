//! Absolute clock for one standalone CLI invocation, including blocking startup.
use super::{write_stdout, RunDeadline, RunStatus, StreamResult};
use std::sync::{Arc, Mutex};
use std::time::Duration;

tokio::task_local! {
    // Only the top-level CLI future owns output and dispatch. The runner
    // receives its clock explicitly through the normal session binding.
    static COMMAND: CommandDeadline;
}

#[derive(PartialEq)]
enum Phase {
    Starting,
    Running,
    Reported,
}

/// A single monotonic budget from CLI parsing through the final turn.
#[derive(Clone)]
pub struct CommandDeadline {
    clock: RunDeadline,
    seconds: u64,
    phase: Arc<Mutex<Phase>>,
}

impl CommandDeadline {
    /// Start the clock before constructing Tokio or waiting for stdin.
    /// Only the standalone CLI may install this supervisor. It exits the
    /// process on expiry if startup is blocked or cancellation stalls.
    pub fn start(seconds: u64, machine: bool) -> Self {
        let deadline = Self {
            clock: RunDeadline::new(Duration::from_secs(seconds)),
            seconds,
            phase: Arc::new(Mutex::new(Phase::Starting)),
        };
        let supervisor = deadline.clone();
        std::thread::spawn(move || supervisor.supervise(machine));
        deadline
    }

    /// Apply the clock only to this invocation, including keyed submissions.
    pub async fn scope(self, command: impl std::future::Future<Output = ()>) {
        COMMAND.scope(self, command).await;
    }

    /// Supervise from a separate OS thread. A synchronous read of stdin or
    /// local configuration can prevent even a biased Tokio timer from polling.
    /// Once dispatched, leave cancellation, draining and reporting to the
    /// runner, with a finite fallback for a stuck host.
    fn supervise(self, machine: bool) {
        std::thread::sleep(self.clock.remaining());
        let mut phase = self.phase.lock().unwrap();
        if *phase == Phase::Running {
            drop(phase);
            std::thread::sleep(Duration::from_secs(12));
            phase = self.phase.lock().unwrap();
        }
        if *phase == Phase::Reported {
            return;
        }
        let error = self.message();
        if machine {
            let terminal = StreamResult {
                termination: Some(RunStatus::TimedOut),
                ..StreamResult::default()
            };
            let _ = write_stdout(format_args!("{}\n", terminal.frame(Some(&error))));
        }
        eprintln!("{error}");
        std::process::exit(1);
    }

    fn message(&self) -> String {
        format!("command deadline exceeded after {}s", self.seconds)
    }
}

pub(super) fn current() -> Option<RunDeadline> {
    COMMAND.try_with(|deadline| deadline.clock).ok()
}

pub(super) fn timeout_message() -> Option<String> {
    COMMAND.try_with(CommandDeadline::message).ok()
}

// Recheck after synchronous work even if the supervisor has not been scheduled.
pub(super) fn check_startup(terminal: &mut StreamResult) -> Result<(), String> {
    if current().is_some_and(|clock| clock.remaining().is_zero()) {
        terminal.termination = Some(RunStatus::TimedOut);
        return Err(timeout_message().expect("command clock is installed"));
    }
    Ok(())
}

// Hand over to the biased stop check before polling the execution handler.
// An already expired clock must never receive a fresh execution budget.
pub(super) fn dispatch() {
    let _ = COMMAND.try_with(|deadline| {
        *deadline.phase.lock().unwrap() = Phase::Running;
    });
}

// Serialize the terminal write with the fallback so they cannot both emit a
// result (even when a receipt is replayed or startup fails).
pub(super) fn report<T>(write: impl FnOnce() -> T) -> T {
    let command = COMMAND.try_with(Clone::clone).ok();
    let phase = command.as_ref().map(|d| d.phase.lock().unwrap());
    let result = write();
    if let Some(mut phase) = phase {
        *phase = Phase::Reported;
    }
    result
}
