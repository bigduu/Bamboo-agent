//! Cancellation for one headless invocation, including successor activations.
use std::sync::{Arc, Weak};

use bamboo_tools::tools::exec_command::ExecCommandScope;
use parking_lot::Mutex;
use tokio_util::sync::CancellationToken;

use super::SessionActivationRouter;
use bamboo_agent_core::ToolExecutor;

/// One prompt runs at a time per headless Root. A fresh binding for a
/// resumed prompt deliberately excludes resources of earlier invocations.
pub struct HeadlessRun {
    root: String,
    instructions: Option<Arc<str>>,
    prompt_tools: std::sync::OnceLock<Arc<dyn ToolExecutor>>,
    runners: Mutex<Vec<Weak<HeadlessRunner>>>,
    retired: tokio::sync::Notify,
    stopped: CancellationToken,
    commands: Arc<ExecCommandScope>,
    last_response: Mutex<Option<(&'static str, usize)>>,
}

/// Keep a cancelled lineage alive until its queued launches and tasks retire.
pub(crate) struct HeadlessRunner {
    run: Arc<HeadlessRun>,
    session_id: String,
    token: CancellationToken,
}

impl Drop for HeadlessRunner {
    fn drop(&mut self) {
        // No runner lock here: the last strong reference can be dropped
        // while walking the weak entries during cancellation. One invocation
        // has one waiter. Keep one permit even if it hasn't begun waiting.
        self.run.retired.notify_one();
    }
}

impl HeadlessRunner {
    pub(crate) fn is_cancelled(&self) -> bool {
        self.token.is_cancelled()
    }

    /// A queued child belongs to the invocation that admitted it even if a
    /// later prompt has rebound the router by the time the job is dequeued.
    pub(crate) fn register_execution(
        &self,
        root: &str,
        cancel: &CancellationToken,
    ) -> Option<(Arc<HeadlessRunner>, Arc<ExecCommandScope>)> {
        (self.run.root == root).then(|| {
            (
                self.run.register(&self.session_id, cancel.clone()),
                self.run.commands.clone(),
            )
        })
    }
}

impl SessionActivationRouter {
    /// A child or a retiring runner for a previous prompt must not overwrite
    /// the current invocation's result.
    pub(crate) fn begin_headless_round(&self, session: &str) -> Option<Arc<HeadlessRun>> {
        let run = self.current_headless_root(session)?;
        // A failed follow-up must not inherit a previous tool round's reason.
        *run.last_response.lock() = None;
        Some(run)
    }

    fn current_headless_root(&self, session: &str) -> Option<Arc<HeadlessRun>> {
        let commands = ExecCommandScope::current()?;
        let run = self.headless.lock().get(session)?.upgrade()?;
        Arc::ptr_eq(&commands, &run.commands).then_some(run)
    }

    pub(crate) fn headless_instructions(&self, session: &str) -> Option<Arc<str>> {
        self.current_headless_root(session)?.instructions.clone()
    }

    pub(crate) fn headless_tools(&self, session: &str) -> Option<Arc<dyn ToolExecutor>> {
        self.current_headless_root(session)?
            .prompt_tools
            .get()
            .cloned()
    }

    pub(crate) fn has_live_headless_root(&self, id: &str) -> bool {
        self.headless
            .lock()
            .get(id)
            .and_then(Weak::upgrade)
            .is_some_and(|run| !run.stopped.is_cancelled())
    }

    pub fn bind_headless_run(&self, root: String) -> Arc<HeadlessRun> {
        self.bind_headless_run_with_instructions(root, None)
    }

    /// Bind Host-approved instructions to this invocation's Root only. Never
    /// inherit them through a Child's shared command scope or a later binding.
    pub fn bind_headless_run_with_instructions(
        &self,
        root: String,
        instructions: Option<Arc<str>>,
    ) -> Arc<HeadlessRun> {
        let run = Arc::new(HeadlessRun {
            instructions,
            prompt_tools: std::sync::OnceLock::new(),
            commands: Arc::new(ExecCommandScope::headless(&root)),
            last_response: Mutex::default(),
            root,
            runners: Mutex::default(),
            retired: tokio::sync::Notify::new(),
            stopped: CancellationToken::new(),
        });
        if std::env::var_os("BAMBOO_SHELL_SANDBOX").as_deref()
            != Some(std::ffi::OsStr::new("project"))
        {
            // Optional capability. If staging fails, never advertise a stale
            // path and still allow unrelated headless work to proceed.
            if let Err(error) = run.commands.prepare_comparison(&run.root) {
                tracing::debug!(%error, "candidate comparison helper unavailable");
            }
        }
        let mut roots = self.headless.lock();
        roots.retain(|_, binding| binding.strong_count() != 0);
        roots.insert(run.root.clone(), Arc::downgrade(&run));
        run
    }

    /// Register before spawn so that even a runner queued during shutdown
    /// sees a cancelled token before its first model or tool dispatch.
    pub(crate) fn register_headless_runner(
        &self,
        root: &str,
        session_id: &str,
        cancel: &CancellationToken,
    ) -> Option<(Arc<HeadlessRunner>, Arc<ExecCommandScope>)> {
        let run = self.headless.lock().get(root)?.upgrade()?;
        Some((
            run.register(session_id, cancel.clone()),
            run.commands.clone(),
        ))
    }

    /// Capture the CLI invocation before spawning a decision or tool replay.
    /// The receipt can outlive the caller, and replay runs before agent startup.
    /// Ordinary server requests have no bound invocation.
    pub fn scope_headless_approval<F: std::future::Future>(
        &self,
        session_id: &str,
        cancel: &CancellationToken,
        work: F,
    ) -> impl std::future::Future<Output = F::Output> {
        let binding = self.register_headless_runner(session_id, session_id, cancel);
        async move {
            let (_guard, commands) = binding.unzip();
            match commands {
                Some(commands) => commands.scope(work).await,
                None => work.await,
            }
        }
    }

    pub(crate) fn register_headless_launch(
        &self,
        parent_id: &str,
        child_id: &str,
    ) -> Option<Arc<HeadlessRunner>> {
        let run = {
            let roots = self.headless.lock();
            // A nested launch names its immediate parent, not the Root.
            roots.get(parent_id).and_then(Weak::upgrade).or_else(|| {
                roots.values().filter_map(Weak::upgrade).find(|run| {
                    run.runners
                        .lock()
                        .iter()
                        .filter_map(Weak::upgrade)
                        .any(|entry| entry.session_id == parent_id)
                })
            })?
        };
        Some(run.register(child_id, CancellationToken::new()))
    }
}

impl HeadlessRun {
    /// This invocation's Root only. Children, later prompts and ambient
    /// sessions cannot acquire tools from the router by knowing a session ID.
    pub fn bind_prompt_tools(&self, tools: Arc<dyn ToolExecutor>) {
        let _ = self.prompt_tools.set(tools);
    }
    pub(crate) fn record_model_response(&self, reason: &'static str, tool_calls: usize) {
        *self.last_response.lock() = Some((reason, tool_calls));
    }

    /// Normalized finish reason and number of calls in the last root response.
    pub fn last_model_response(&self) -> Option<(&'static str, usize)> {
        *self.last_response.lock()
    }

    /// Counts of actual initial observations in this invocation.
    pub fn assumption_summary(&self) -> serde_json::Value {
        let mut summary = self.commands.assumption_summary();
        summary["shared_premise_warnings"] =
            serde_json::json!(self.commands.shared_premise_warnings());
        summary["context"] = self.commands.context_summary();
        summary
    }

    /// Successful foreground commands when inline guidance was selected.
    pub fn acceptance_guidance_after_commands(&self) -> Option<usize> {
        self.commands.acceptance_guidance_after_commands()
    }

    /// Successful foreground commands when a separate reporting round was requested.
    pub fn acceptance_review_after_commands(&self) -> Option<usize> {
        self.commands.acceptance_review_after_commands()
    }

    pub fn bind_read_scope(&self, scope: Arc<bamboo_tools::tools::read::ReadScope>) {
        self.commands.bind_read_scope(scope);
    }

    pub fn enable_argument_recovery(&self) {
        self.commands.enable_argument_recovery(&self.root);
    }

    pub fn enable_output_recovery(
        &self,
        recovery: Arc<bamboo_tools::tools::exec_command::OutputRecovery>,
    ) {
        self.commands.enable_output_recovery(recovery);
    }

    /// Register the temporary working copy for this invocation's root only.
    pub fn set_input_copy(&self, directory: std::path::PathBuf) {
        self.commands.set_input_copy(self.root.clone(), directory);
    }

    fn register(
        self: &Arc<Self>,
        session_id: &str,
        token: CancellationToken,
    ) -> Arc<HeadlessRunner> {
        let runner = Arc::new(HeadlessRunner {
            run: self.clone(),
            session_id: session_id.into(),
            token,
        });
        let mut runners = self.runners.lock();
        runners.retain(|entry| entry.strong_count() != 0);
        runners.push(Arc::downgrade(&runner));
        if self.stopped.is_cancelled() {
            runner.token.cancel();
        }
        runner
    }

    pub fn cancel(&self) {
        self.stopped.cancel();
        for runner in self.runners.lock().iter().filter_map(Weak::upgrade) {
            runner.token.cancel();
        }
        self.commands.cancel();
    }

    /// Wake the CLI to recheck active runners and the persisted result.
    /// Retirements may coalesce. A wake alone never proves completion.
    pub async fn runner_retired(&self) {
        self.retired.notified().await;
    }

    pub fn active(&self) -> bool {
        self.runners
            .lock()
            .iter()
            .any(|entry| entry.strong_count() != 0)
    }

    pub async fn drain_commands(&self) -> bool {
        self.commands.drain().await
    }

    pub async fn finish_transient_commands(&self) -> bool {
        self.commands.finish().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn client_instructions_require_the_current_root_and_command_scope() {
        let router = SessionActivationRouter::new();
        let _run = router.bind_headless_run_with_instructions("a".into(), Some("metric".into()));
        let (_owner, scope) = router
            .register_headless_runner("a", "a", &CancellationToken::new())
            .unwrap();
        assert!(router.headless_instructions("a").is_none());
        scope
            .scope(async {
                assert_eq!(router.headless_instructions("a").as_deref(), Some("metric"));
                assert!(router.headless_instructions("child").is_none());
                let _replacement =
                    router.bind_headless_run_with_instructions("a".into(), Some("imperial".into()));
                assert!(router.headless_instructions("a").is_none());
            })
            .await;
    }

    #[tokio::test]
    async fn parallel_headless_roots_keep_their_runners_and_successor_rounds() {
        let router = SessionActivationRouter::new();
        let a = router.bind_headless_run("a".into());
        let b = router.bind_headless_run("b".into());
        assert!(router.has_live_headless_root("a"));
        assert!(router.has_live_headless_root("b"));
        let token_a = CancellationToken::new();
        let token_b = CancellationToken::new();
        let (_owner_a, scope_a) = router.register_headless_runner("a", "a", &token_a).unwrap();
        let (owner_b, scope_b) = router.register_headless_runner("b", "b", &token_b).unwrap();
        let child_a = router.register_headless_launch("a", "child-a").unwrap();
        scope_b
            .scope(async {
                assert!(router.begin_headless_round("a").is_none());
                router
                    .begin_headless_round("b")
                    .unwrap()
                    .record_model_response("end_turn", 0);
            })
            .await;
        b.cancel();
        assert!(token_b.is_cancelled());
        assert!(!token_a.is_cancelled() && !child_a.is_cancelled());
        drop((owner_b, b));
        assert!(!router.has_live_headless_root("b"));
        scope_a
            .scope(async {
                router
                    .begin_headless_round("a")
                    .unwrap()
                    .record_model_response("length", 0);
            })
            .await;
        assert_eq!(a.last_model_response(), Some(("length", 0)));
        let nested = router
            .register_headless_launch("child-a", "nested")
            .unwrap();
        a.cancel();
        assert!(token_a.is_cancelled() && child_a.is_cancelled() && nested.is_cancelled());
    }

    #[tokio::test]
    async fn queued_approval_keeps_the_original_root_and_cancellation() {
        let router = SessionActivationRouter::new();
        let run = router.bind_headless_run("root".into());
        let token = CancellationToken::new();
        let work = router.scope_headless_approval("root", &token, async {
            ExecCommandScope::current().unwrap()
        });
        assert!(run.active());
        let newer = router.bind_headless_run("root".into());
        run.cancel();
        assert!(token.is_cancelled());
        assert!(Arc::ptr_eq(&work.await, &run.commands));
        assert!(!run.active());
        assert!(!newer.active());
        let other = CancellationToken::new();
        router
            .scope_headless_approval("other", &other, async {
                assert!(ExecCommandScope::current().is_none());
                newer.cancel();
                assert!(!other.is_cancelled());
            })
            .await;
    }

    #[tokio::test]
    async fn last_model_response_belongs_to_the_current_root_round_only() {
        let router = SessionActivationRouter::new();
        let run = router.bind_headless_run("root".into());
        run.commands
            .scope(async {
                let round = router.begin_headless_round("root").unwrap();
                round.record_model_response("tool_calls", 1);
                assert!(router.begin_headless_round("child").is_none());
                assert_eq!(run.last_model_response(), Some(("tool_calls", 1)));
                let next = router.begin_headless_round("root").unwrap();
                assert_eq!(run.last_model_response(), None);
                let replacement = router.bind_headless_run("root".into());
                assert!(router.begin_headless_round("root").is_none());
                next.record_model_response("length", 0);
                assert_eq!(replacement.last_model_response(), None);
            })
            .await;
    }

    #[tokio::test]
    async fn live_headless_root_excludes_children_and_cancelled_or_replaced_runs() {
        let router = SessionActivationRouter::new();
        let run = router.bind_headless_run("root".into());
        assert!(router.has_live_headless_root("root"));
        assert!(!router.has_live_headless_root("child"));
        run.cancel();
        assert!(!router.has_live_headless_root("root"));
        let other = router.bind_headless_run("other".into());
        assert!(router.has_live_headless_root("other"));
        drop(other);
        assert!(!router.has_live_headless_root("other"));
    }

    #[tokio::test]
    async fn retirement_is_local_and_remembered_until_the_cli_checks() {
        use futures::FutureExt;
        let router = SessionActivationRouter::new();
        let run = router.bind_headless_run("root".into());
        let active = CancellationToken::new();
        let root = router
            .register_headless_runner("root", "root", &active)
            .unwrap();
        let child = router.register_headless_launch("root", "child").unwrap();
        let pending = child.clone();
        drop(child);
        assert!(run.runner_retired().now_or_never().is_none());
        drop(root);
        assert!(run.runner_retired().now_or_never().is_some());
        assert!(run.active());
        let newer = router.bind_headless_run("root".into());
        drop(pending);
        assert!(run.runner_retired().now_or_never().is_some());
        assert!(newer.runner_retired().now_or_never().is_none());
        assert!(!run.active());
    }

    #[test]
    fn headless_child_cancel_follows_original_launch_and_never_crosses_roots() {
        let router = SessionActivationRouter::new();
        let run = router.bind_headless_run("root".into());
        let active = CancellationToken::new();
        let root = router
            .register_headless_runner("root", "root", &active)
            .unwrap();
        let launch = router.register_headless_launch("root", "child").unwrap();
        let nested = router.register_headless_launch("child", "nested").unwrap();
        assert!(router
            .register_headless_launch("other", "unrelated")
            .is_none());
        run.cancel();
        assert!(active.is_cancelled() && launch.is_cancelled() && nested.is_cancelled());
        drop((root, nested));
        assert!(run.active());
        let newer = router.bind_headless_run("root".into());
        let token = CancellationToken::new();
        let child = launch.register_execution("root", &token).unwrap();
        assert!(token.is_cancelled());
        assert!(!newer.active());
        drop((child, launch));
        assert!(!run.active());
    }
}
