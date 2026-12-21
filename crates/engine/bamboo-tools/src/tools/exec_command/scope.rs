//! Per-invocation command ownership across initial delivery and later polls.
use std::future::Future;
use std::sync::{Arc, Mutex};

mod delivery;
pub(super) use delivery::Condition;
mod review_budget;
mod verification;
use super::receipt_archive::arguments::Arguments;
use super::{bash_runtime::ShellSession, timeout_at, Instant, BACKGROUND_EXEC_STOP_TIMEOUT};

tokio::task_local! {
    static CURRENT: Arc<ExecCommandScope>;
}

#[derive(Default)]
struct State {
    recovery: Option<Arc<super::OutputRecovery>>,
    stopped: bool,
    cancelled: bool,
    headless_root: Option<String>,
    stop_rejected: bool,
    input_copy: Option<(String, std::path::PathBuf)>,
    comparison: Option<(String, tempfile::TempDir)>,
    receipts: super::receipt_archive::Archive,
    arguments: Option<Arguments>,
    chat_input: Option<bamboo_llm::provider::ChatInput>,
    state_context: verification::Metrics,
    review_budget: review_budget::Budget,
    observations: super::assumption::Stats,
    verification: super::assumption::ledger::Ledger,
    behavior: super::behavior::Ledger,
    commands: Vec<Arc<ShellSession>>,
}

impl State {
    fn recording(&self, session: &str) -> bool {
        !self.stopped && self.headless_root.as_deref() == Some(session) && self.recovery.is_some()
    }
}

/// Observes only commands started inside this scope. Polling an existing
/// command never transfers its ownership. Normal Drop leaves services alone.
#[derive(Default)]
pub struct ExecCommandScope(Mutex<State>);

impl ExecCommandScope {
    /// Bind root authority to an invocation, independent of optional
    /// filesystem helpers, shell sandbox and persisted session history.
    pub fn headless(root: &str) -> Self {
        Self(Mutex::new(State {
            headless_root: Some(root.to_owned()),
            ..State::default()
        }))
    }

    pub fn tracks_candidates(&self, session: &str) -> bool {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.recording(session)
    }

    /// Siblings settle together. A parallel observation cannot revalidate
    /// another check from the same batch.
    pub fn finish_observation_batch(&self, session: &str) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.recording(session) {
            state.verification.finish_contrast_batch();
        }
    }

    pub(super) fn validate_prediction(
        &self,
        session: &str,
        args: &super::ExecCommandArgs,
        tracked: bool,
    ) -> Result<(), super::ToolError> {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if !state.stopped && state.headless_root.as_deref() == Some(session) {
            if let Some(super::assumption::Decision::Predict(p)) = &args.assumption {
                p.validate_contract()?;
                if let Some(id) = p.candidate_id {
                    if !tracked || !state.recovery.as_ref().is_some_and(|r| r.has_candidate(id)) {
                        return Err(super::ToolError::InvalidArguments("Host check requires a current measured candidate in a complete tracked root. Command did not start.".into()));
                    }
                }
            }
        }
        Ok(())
    }

    pub fn measures_chat_input(&self, session: &str) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .recording(session)
    }

    pub fn record_chat_input(&self, session: &str, input: bamboo_llm::provider::ChatInput) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.recording(session) {
            state
                .chat_input
                .get_or_insert_with(Default::default)
                .include(input);
        }
    }

    pub fn verification_summary(&self) -> serde_json::Value {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let running = state.command_running();
        let snapshot = state
            .recovery
            .as_ref()
            .and_then(|r| r.snapshot(state.cancelled));
        let behavior = state.behavior.summary(snapshot.as_ref().map(|s| &s.0));
        let delivery = state.delivery(snapshot.as_ref().map(|s| &s.0), running);
        let mut report = state.verification.summary(snapshot);
        report["behavior"] = behavior;
        if state.recovery.is_some() && state.headless_root.is_some() {
            report["delivery"] = serde_json::json!(delivery);
        }
        report["receipt_context"] = state.receipts.stats();
        if let Some(archive) = state.arguments.as_ref() {
            report["argument_context"] = archive.stats();
        }
        if state.state_context.presentations > 0 {
            report["state_context"] = serde_json::json!(state.state_context);
            report["review_budget"] = serde_json::json!(state.review_budget);
        }
        if let Some(input) = state.chat_input {
            report["prompt_footprint"] = serde_json::json!(input);
        }
        report
    }

    pub(super) fn input_reference(
        &self,
        id: u64,
        command: &str,
    ) -> Option<super::assumption::fields::Fields> {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.stopped || !state.recovery.as_ref()?.frame()?.has_output() {
            return None;
        }
        state.verification.input_reference(id, command)
    }

    pub(super) fn record_behavior(
        &self,
        result: &mut super::ExecSessionResult,
        measurement: Option<super::behavior::Measurement>,
        outputs: Option<&super::recovery::CommandOutputs>,
    ) {
        let Some(id) = result.command_id else { return };
        // current_frame resolves the active scope, so do not hold its lock.
        let current = outputs.and_then(|o| o.current_frame());
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.stopped {
            return;
        }
        result.behavior = if let Some(measurement) = measurement {
            let binding = outputs.and_then(|o| o.binding());
            Some(
                state
                    .behavior
                    .record(id, measurement, binding, current.as_ref()),
            )
        } else {
            current
                .as_ref()
                .and_then(|frame| state.behavior.recheck(frame))
        };
    }

    pub(super) fn record_observation(
        &self,
        session: &str,
        result: &mut super::ExecSessionResult,
        probe: Option<&super::assumption::ledger::Probe>,
        args: &super::ExecCommandArgs,
        outputs: Option<&super::recovery::CommandOutputs>,
    ) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if !state.stopped && state.headless_root.as_deref() == Some(session) {
            // Commit only after initial delivery. Launch errors and cancelled
            // tool futures cannot leave a phantom check or deferral.
            if let Some(probe) = probe {
                result.verification = Some(probe.initial(result));
                state.verification.register(probe);
            }
            if let Some(id) = result.command_id {
                let native = matches!(&args.assumption, Some(super::assumption::Decision::Predict(p)) if p.candidate_id.is_some());
                if let Some(fields) = (!native)
                    .then(|| super::assumption::report(result))
                    .flatten()
                {
                    let observed = state.verification.observe(id, fields);
                    result.host_observation = Some(observed);
                    if probe.is_some()
                        && state.recording(session)
                        && outputs
                            .zip(state.recovery.as_ref())
                            .is_some_and(|(o, owner)| o.before_outputs(id, owner))
                    {
                        result.host_observation = Some(
                            state
                                .verification
                                .retain_input(id, &args.cmd)
                                .unwrap_or(observed),
                        );
                    }
                }
                if probe.is_some() || result.host_observation.is_some() {
                    state.verification.bind(
                        id,
                        outputs
                            .filter(|_| result.session_id.is_none())
                            .and_then(|o| o.binding()),
                    );
                }
            }
            if let Some(id) = result.command_id {
                if state.recording(session) {
                    if let (Some(super::assumption::Decision::Predict(p)), Some(check)) =
                        (&args.assumption, result.assumption_check)
                    {
                        state.verification.record_contrast(id, p, check);
                    }
                }
            }
            if let (Some(id), Some(super::assumption::Decision::Defer(d))) =
                (result.command_id, &args.assumption)
            {
                state.verification.defer(id, d.defer);
            }
            state.observations.record(result);
            let tracked = state.recording(session);
            let State {
                receipts,
                arguments,
                ..
            } = &mut *state;
            receipts.remember(
                result,
                tracked,
                arguments.as_mut().map(|a| (a, args.cmd.as_str())),
            );
        }
    }

    /// Gate live Host-only capabilities on the invocation that owns this root.
    pub fn owns_live_root(&self, session: &str) -> bool {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        !state.stopped && state.headless_root.as_deref() == Some(session)
    }

    /// Only older successful receipts from this invocation can be abbreviated.
    pub fn has_receipt_archive(&self, session: &str) -> bool {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        !state.stopped
            && state.headless_root.as_deref() == Some(session)
            && (state.receipts.available()
                || state.arguments.as_ref().is_some_and(Arguments::available))
    }

    /// Bind retention to this invocation at admission, never to process environment.
    pub fn enable_argument_recovery(&self, session: &str) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if !state.stopped && state.headless_root.as_deref() == Some(session) {
            state.arguments.get_or_insert_with(Arguments::default);
        }
    }

    pub fn has_argument_archive(&self, session: &str) -> bool {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        !state.stopped
            && state.headless_root.as_deref() == Some(session)
            && state.arguments.as_ref().is_some_and(Arguments::available)
    }

    pub fn argument_preview(
        &self,
        session: &str,
        command: u64,
        output: &str,
        call: &str,
        original: &str,
    ) -> Option<String> {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.stopped || state.headless_root.as_deref() != Some(session) {
            return None;
        }
        state
            .arguments
            .as_mut()?
            .preview(command, output, call, original)
    }

    pub fn record_argument_preview(&self, session: &str, call: &str, text: &str) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if !state.stopped && state.headless_root.as_deref() == Some(session) {
            if let Some(archive) = state.arguments.as_mut() {
                archive.presented(call, text);
            }
        }
    }

    pub fn receipt_preview(
        &self,
        session: &str,
        command_id: u64,
        output: &str,
    ) -> Option<serde_json::Value> {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.stopped || state.headless_root.as_deref() != Some(session) {
            return None;
        }
        state
            .receipts
            .preview(command_id, output, state.recording(session))
    }

    pub fn record_receipt_preview(&self, session: &str, receipt: &serde_json::Value) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if !state.stopped && state.headless_root.as_deref() == Some(session) {
            state.receipts.presented(receipt);
        }
    }

    pub(super) fn read_receipt(
        &self,
        session: &str,
        handle: &str,
        id: Option<u64>,
        offset: u64,
        limit: Option<usize>,
    ) -> Result<super::ExecSessionResult, super::ToolError> {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.stopped || state.headless_root.as_deref() != Some(session) {
            return Err(super::receipt_archive::missing());
        }
        if Arguments::is_handle(handle) {
            return state
                .arguments
                .as_mut()
                .ok_or_else(super::receipt_archive::missing)?
                .page(handle, id, offset, limit);
        }
        state.receipts.page(handle, id, offset, limit)
    }

    /// Root-only aggregate. Does not store predictions, commands or outputs.
    pub fn assumption_summary(&self) -> serde_json::Value {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        serde_json::json!(state.observations)
    }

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

    /// Publish a standalone library to this prompt's ordinary root shell only.
    /// Bamboo never imports model code, starts Python or runs a candidate here.
    pub fn prepare_comparison(&self, root: &str) -> std::io::Result<()> {
        use std::io::Write;
        #[cfg(unix)]
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

        let mut builder = tempfile::Builder::new();
        // TMPDIR can also be a recovery root. Keep host-provided code
        // outside the set of visible, newly created task outputs.
        builder.prefix(".bamboo-compare-");
        #[cfg(unix)]
        builder.permissions(std::fs::Permissions::from_mode(0o700));
        let directory = if super::evaluation::enabled() {
            let helpers = std::env::var_os("BAMBOO_EVALUATION_HELPERS")
                .map(std::path::PathBuf::from)
                .filter(|path| path.is_absolute())
                .ok_or_else(|| std::io::Error::other("no dedicated evaluation helper mount"))?;
            builder.tempdir_in(helpers)?
        } else {
            builder.tempdir()?
        };
        let mut options = std::fs::OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        options.mode(0o400);
        options
            .open(directory.path().join("compare.py"))?
            .write_all(include_bytes!("compare.py"))?;
        self.0.lock().unwrap_or_else(|e| e.into_inner()).comparison =
            Some((root.into(), directory));
        Ok(())
    }

    pub fn comparison(&self, session: &str) -> Option<std::path::PathBuf> {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state
            .comparison
            .as_ref()
            .filter(|(owner, _)| owner == session)
            .map(|(_, dir)| dir.path().join("compare.py"))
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
        state.cancelled |= include_services;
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

#[cfg(test)]
mod tests {
    use super::ExecCommandScope;

    #[test]
    fn chat_input_only_tracks_the_bound_root() {
        let scope = ExecCommandScope::headless("main");
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let work = root.join("work");
        let private = root.join("private");
        std::fs::create_dir(&work).unwrap();
        std::fs::create_dir(&private).unwrap();
        assert!(!scope.measures_chat_input("main"));
        let recovery =
            super::super::OutputRecovery::begin(&private, &[work], &[], None, "main").unwrap();
        scope.enable_output_recovery(recovery.clone());
        assert!(scope.tracks_candidates("main"));
        assert!(scope.measures_chat_input("main"));
        assert!(!scope.measures_chat_input("child"));
        scope.record_chat_input("child", Default::default());
        assert!(scope
            .verification_summary()
            .get("prompt_footprint")
            .is_none());
        scope.record_chat_input("main", Default::default());
        assert!(scope.verification_summary()["prompt_footprint"].is_object());
        recovery.finish("finished").unwrap();
    }

    #[test]
    fn comparison_helper_lives_only_in_the_bound_root_scope() {
        let scope = ExecCommandScope::default();
        assert!(scope.comparison("root").is_none());
        scope.prepare_comparison("root").unwrap();
        assert!(scope.comparison("child").is_none());
        let helper = scope.comparison("root").unwrap();
        let directory = helper.parent().unwrap();
        assert_eq!(std::fs::read_dir(directory).unwrap().count(), 1);
        assert_eq!(
            std::fs::read(&helper).unwrap(),
            include_bytes!("compare.py")
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                helper.metadata().unwrap().permissions().mode() & 0o777,
                0o400
            );
            assert_eq!(
                directory.metadata().unwrap().permissions().mode() & 0o077,
                0
            );
        }
        drop(scope);
        assert!(!directory.exists());
    }
}
