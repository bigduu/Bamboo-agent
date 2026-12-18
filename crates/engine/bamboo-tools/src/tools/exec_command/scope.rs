//! Per-invocation command ownership across initial delivery and later polls.
use std::future::Future;
use std::sync::{Arc, Mutex};

use super::{bash_runtime::ShellSession, timeout_at, Instant, BACKGROUND_EXEC_STOP_TIMEOUT};

tokio::task_local! {
    static CURRENT: Arc<ExecCommandScope>;
}

#[derive(Default)]
struct State {
    recovery: Option<Arc<super::OutputRecovery>>,
    stopped: bool,
    stop_rejected: bool,
    input_copy: Option<(String, std::path::PathBuf)>,
    commands: Vec<Arc<ShellSession>>,
}

/// Observes only commands started inside this scope. Polling an existing
/// command never transfers its ownership. Normal Drop leaves services alone.
#[derive(Default)]
pub struct ExecCommandScope(Mutex<State>);

impl ExecCommandScope {
    pub fn enable_output_recovery(&self, recovery: Arc<super::OutputRecovery>) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).recovery = Some(recovery);
    }

    pub(super) fn recovery() -> Option<Arc<super::OutputRecovery>> {
        let scope = Self::current()?;
        let state = scope.0.lock().unwrap_or_else(|e| e.into_inner());
        state.recovery.clone()
    }

    /// The host owns the directory. Child sessions inherit cancellation but
    /// must not gain a new path into the root session's local input data.
    pub fn set_input_copy(&self, root: String, directory: std::path::PathBuf) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).input_copy = Some((root, directory));
    }

    pub fn input_copy(&self, session: &str) -> Option<std::path::PathBuf> {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state
            .input_copy
            .as_ref()
            .filter(|(id, _)| id == session)
            .map(|(_, path)| path.clone())
    }

    /// Capture explicitly before spawning a separately scheduled executor.
    pub fn current() -> Option<Arc<Self>> {
        CURRENT.try_with(Arc::clone).ok()
    }

    pub async fn scope<F: Future>(self: &Arc<Self>, future: F) -> F::Output {
        CURRENT.scope(self.clone(), future).await
    }

    pub(in crate::tools) fn stopped() -> bool {
        CURRENT
            .try_with(|scope| scope.0.lock().unwrap_or_else(|e| e.into_inner()).stopped)
            .unwrap_or(false)
    }

    pub(in crate::tools) fn register(shell: &Arc<ShellSession>) {
        let _ = CURRENT.try_with(|scope| {
            let mut state = scope.0.lock().unwrap_or_else(|e| e.into_inner());
            // The registry retains captures beyond their task lifetime.
            state
                .commands
                .retain(|command| command.status() == "running");
            state.commands.push(shell.clone());
            if state.stopped {
                // Spawn raced cancellation between admission and publication.
                state.stop_rejected |= !stop(shell);
            }
        });
    }

    pub fn cancel(&self) {
        self.stop_commands(true);
    }

    /// Quiescence is the boundary for ordinary transient work. A service
    /// exemption applies only to success and never transfers ownership.
    pub async fn finish(&self) -> bool {
        self.stop_commands(false);
        self.drain_commands(false).await
    }

    fn stop_commands(&self, include_services: bool) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.stopped = true;
        let mut rejected = false;
        for shell in selected(&state, include_services) {
            rejected |= !stop(shell);
        }
        state.stop_rejected |= rejected;
    }

    /// Call after executor shutdown. The sole process owner publishes completion
    /// after reaping the group and draining the pipes. Preserve the output cursor.
    pub async fn drain(&self) -> bool {
        self.drain_commands(true).await
    }

    async fn drain_commands(&self, include_services: bool) -> bool {
        let (commands, mut confirmed) = {
            let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
            let commands: Vec<_> = selected(&state, include_services).cloned().collect();
            (commands, !state.stop_rejected)
        };
        let deadline = Instant::now() + BACKGROUND_EXEC_STOP_TIMEOUT;
        timeout_at(deadline, async {
            for shell in commands {
                let capture = shell.polled.as_ref().expect("registered exec command");
                capture.completed.wait().await;
                confirmed &= capture.output.lock().await.cleanup_confirmed;
            }
            confirmed
        })
        .await
        .unwrap_or(false)
    }
}

fn selected(state: &State, include_services: bool) -> impl Iterator<Item = &Arc<ShellSession>> {
    state.commands.iter().filter(move |shell| {
        include_services
            || !shell
                .polled
                .as_ref()
                .expect("registered exec command")
                .service
    })
}

fn stop(shell: &ShellSession) -> bool {
    if shell.status() != "running" {
        return true;
    }
    if let Some(owner) = &shell.initial_handoff {
        return owner.request_invocation_stop();
    }
    shell.request_owned_exec_stop()
}
