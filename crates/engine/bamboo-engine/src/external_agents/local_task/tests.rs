//! Exercise the native backend through the production spawn, Agent, Inbox and
//! canonical Actor writer. Only the provider is controlled by the test; no
//! alternate Child runner, Worker executable or broker participates.
use super::*;
use crate::execution::child_log_capture::capture_child_log;
use bamboo_agent_core::tools::{ToolCall, ToolError, ToolResult, ToolSchema};
use bamboo_agent_core::{Message, Role};
use bamboo_domain::{
    ActorActivationStatus, ActorLogicalState, ActorSnapshotLimits, ActorSnapshotPort,
    ActorSnapshotPrincipal, PublicLocalTaskReason, PublicLocalTaskState, SessionActivationPort,
    SessionInboxPort, SessionMessageEnvelope,
};
use bamboo_llm::{LLMChunk, LLMError, LLMProvider, LLMStream};
use std::sync::atomic::AtomicUsize;
use tokio::sync::{broadcast, oneshot, RwLock};

const MODEL: &str = "local-test-model";
const WAIT: Duration = Duration::from_secs(15);

#[cfg(unix)]
mod owned_bash_publication;
mod writer_lifecycle;

#[tokio::test]
async fn planned_update_waits_for_child_preparation_and_actual_finalization() {
    let runner = LocalTaskChildRunner::new(&Config::default(), None, None);
    let preparing = runner.preparations.try_acquire().unwrap();
    assert!(runner.try_hold_for_update().unwrap().is_none());
    drop(preparing);

    let (finish, finished) = oneshot::channel();
    let finalizer = tokio::spawn(async move {
        finished.await.unwrap();
        Ok(())
    });
    lock(&runner.coordinators).push(finalizer);
    assert!(runner.try_hold_for_update().unwrap().is_none());
    assert!(!runner.closed.load(Ordering::Acquire));
    finish.send(()).unwrap();
    let hold = tokio::time::timeout(WAIT, async {
        loop {
            if let Some(hold) = runner.try_hold_for_update().unwrap() {
                return hold;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(lock(&runner.coordinators).is_empty());
    assert!(runner.preparations.try_acquire().is_err());
    drop(hold);
    assert!(runner.preparations.try_acquire().is_ok());
    runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn planned_update_refuses_a_child_finalizer_with_unconfirmed_completion() {
    let runner = LocalTaskChildRunner::new(&Config::default(), None, None);
    let task = tokio::spawn(async { Err("child publication unconfirmed".to_string()) });
    lock(&runner.coordinators).push(task);
    let error = tokio::time::timeout(WAIT, async {
        loop {
            match runner.try_hold_for_update() {
                Err(error) => return error,
                Ok(None) => tokio::task::yield_now().await,
                Ok(Some(_)) => panic!("unconfirmed finalization granted an update hold"),
            }
        }
    })
    .await
    .unwrap();
    assert!(error.to_string().contains("child publication unconfirmed"));
    assert!(runner.try_hold_for_update().is_err());
    assert!(!runner.closed.load(Ordering::Acquire));
}

#[tokio::test]
async fn planned_update_refuses_an_unconfirmed_child_preparation_rollback() {
    let runner = LocalTaskChildRunner::new(&Config::default(), None, None);
    let setup_error = "child writer setup failed";
    assert_eq!(
        runner.record_preparation_failure(setup_error.into(), Ok(())),
        setup_error
    );
    assert!(runner.try_hold_for_update().unwrap().is_some());

    let preparation = runner.preparations.try_acquire().unwrap();
    let error = runner.record_preparation_failure(
        setup_error.into(),
        Err(ActorDirectoryError::Storage("rollback write failed".into())),
    );
    drop(preparation);

    assert!(error.contains("exact claim rollback unconfirmed"));
    assert!(lock(&runner.executions).is_empty());
    assert!(lock(&runner.coordinators).is_empty());
    for _ in 0..2 {
        let Err(reason) = runner.try_hold_for_update() else {
            panic!("unconfirmed preparation rollback granted an update hold");
        };
        assert_eq!(reason.to_string(), error);
    }
    assert_eq!(runner.shutdown().await.unwrap_err(), error);
}

#[tokio::test]
async fn renewal_crossing_entry_and_failed_renewal_do_not_publish_heartbeat() {
    let signals = LiveTaskSignals::default();
    let (acknowledge, acknowledged) = oneshot::channel();
    let queued = signals.observe_renewal(|_| async {
        acknowledged.await.unwrap();
        Ok(())
    });
    tokio::pin!(queued);
    assert!(futures::poll!(&mut queued).is_pending());
    signals.entered_at.set(chrono::Utc::now()).unwrap();
    acknowledge.send(()).unwrap();
    queued.await.unwrap();
    assert!(lock(&signals.renewal_started_at).is_none());

    let failed = || {
        signals.observe_renewal(|_| async {
            Err::<(), _>(ActorDirectoryError::Storage(
                "controlled renewal failure".into(),
            ))
        })
    };
    assert!(matches!(
        failed().await,
        Err(ActorDirectoryError::Storage(_))
    ));
    assert!(lock(&signals.renewal_started_at).is_none());
    let confirmed = signals
        .observe_renewal(|now| async move { Ok(now) })
        .await
        .unwrap();
    assert_eq!(*lock(&signals.renewal_started_at), Some(confirmed));
    assert!(matches!(
        failed().await,
        Err(ActorDirectoryError::Storage(_))
    ));
    assert_eq!(*lock(&signals.renewal_started_at), Some(confirmed));
}

struct EmptyTools;
#[async_trait]
impl ToolExecutor for EmptyTools {
    async fn execute(&self, call: &ToolCall) -> Result<ToolResult, ToolError> {
        Err(ToolError::NotFound(call.function.name.clone()))
    }
    fn list_tools(&self) -> Vec<ToolSchema> {
        Vec::new()
    }
}

struct EmptyCeiling;
#[async_trait]
impl NativeToolCeilingSource for EmptyCeiling {
    async fn observe(&self, _: &Session) -> Result<Vec<String>, String> {
        Ok(Vec::new())
    }
}

#[derive(Debug)]
enum ProviderReply {
    Complete(String),
    Panic,
    Error,
}

#[derive(Debug)]
struct ProviderCall {
    process_id: u32,
    messages: Vec<Message>,
    reply: oneshot::Sender<ProviderReply>,
}
impl ProviderCall {
    fn complete(self, text: &str) {
        assert!(self
            .reply
            .send(ProviderReply::Complete(text.to_string()))
            .is_ok());
    }
    fn sees(&self, text: &str) -> bool {
        self.messages.iter().any(|message| message.content == text)
    }
}

struct ActiveCall(Arc<AtomicUsize>);
impl Drop for ActiveCall {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

struct ControlledProvider {
    calls: mpsc::UnboundedSender<ProviderCall>,
    active: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
}
#[async_trait]
impl LLMProvider for ControlledProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        _tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        model: &str,
    ) -> Result<LLMStream, LLMError> {
        assert_eq!(model, MODEL);
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(active, Ordering::SeqCst);
        let guard = ActiveCall(self.active.clone());
        let (reply, receive) = oneshot::channel();
        self.calls
            .send(ProviderCall {
                process_id: std::process::id(),
                messages: messages.to_vec(),
                reply,
            })
            .expect("provider observation receiver");
        match receive.await.expect("test releases provider") {
            ProviderReply::Complete(text) => {
                // Retain the active-call guard until the stream is consumed or
                // cancelled, rather than counting only request construction.
                let chunks = vec![Ok(LLMChunk::Token(text)), Ok(LLMChunk::Done)];
                Ok(Box::pin(futures::stream::unfold(
                    (chunks.into_iter(), guard),
                    |(mut chunks, guard)| async move {
                        chunks.next().map(|chunk| (chunk, (chunks, guard)))
                    },
                )))
            }
            ProviderReply::Panic => panic!("controlled local provider panic"),
            ProviderReply::Error => Err(LLMError::Auth(
                "controlled permanent provider failure".into(),
            )),
        }
    }
}

struct ProviderControl {
    provider: Arc<ControlledProvider>,
    calls: mpsc::UnboundedReceiver<ProviderCall>,
}
impl ProviderControl {
    fn new() -> Self {
        let (calls, receive) = mpsc::unbounded_channel();
        Self {
            provider: Arc::new(ControlledProvider {
                calls,
                active: Arc::new(AtomicUsize::new(0)),
                peak: Arc::new(AtomicUsize::new(0)),
            }),
            calls: receive,
        }
    }
    async fn next(&mut self) -> ProviderCall {
        tokio::time::timeout(WAIT, self.calls.recv())
            .await
            .expect("production local Agent must reach provider")
            .expect("provider observation channel stays open")
    }
}

struct StartupNotice(mpsc::UnboundedSender<(String, &'static str)>);

impl crate::execution::ChildRunLaunchHook for StartupNotice {
    fn before_child_launch(&self, _job: &SpawnJob, _child_events: broadcast::Sender<AgentEvent>) {}

    fn on_child_startup_blocked(
        &self,
        job: &SpawnJob,
        _parent_events: broadcast::Sender<AgentEvent>,
        reason: &'static str,
    ) {
        let _ = self.0.send((job.child_session_id.clone(), reason));
    }
}

struct Harness {
    home: PathBuf,
    parent: Session,
    store: Arc<bamboo_storage::SessionStoreV2>,
    inbox: Arc<dyn SessionInboxPort>,
    router: Arc<crate::SessionActivationRouter>,
    messenger: Arc<crate::SessionMessenger>,
    runner: Arc<LocalTaskChildRunner>,
    ctx: crate::execution::SpawnContext,
    config: Arc<RwLock<Config>>,
    parent_events: broadcast::Receiver<AgentEvent>,
    coordinator: Arc<crate::ChildCompletionCoordinator>,
    _scheduler: Arc<crate::execution::SpawnScheduler>,
}
impl Harness {
    async fn open(
        home: &std::path::Path,
        parent_id: &str,
        provider: Arc<dyn LLMProvider>,
        max_concurrent: usize,
    ) -> Self {
        Self::open_with_tools(
            home,
            parent_id,
            provider,
            max_concurrent,
            Arc::new(EmptyTools),
            Arc::new(EmptyCeiling),
        )
        .await
    }

    async fn open_with_tools(
        home: &std::path::Path,
        parent_id: &str,
        provider: Arc<dyn LLMProvider>,
        max_concurrent: usize,
        tools: Arc<dyn ToolExecutor>,
        ceiling: Arc<dyn NativeToolCeilingSource>,
    ) -> Self {
        let mut config = Config::default();
        config.subagents_mut().max_concurrent = Some(max_concurrent);
        Self::open_configured(home, parent_id, provider, config, tools, ceiling, false).await
    }

    async fn open_configured(
        home: &std::path::Path,
        parent_id: &str,
        provider: Arc<dyn LLMProvider>,
        mut config_value: Config,
        tools: Arc<dyn ToolExecutor>,
        ceiling: Arc<dyn NativeToolCeilingSource>,
        owned_root: bool,
    ) -> Self {
        let store = Arc::new(
            bamboo_storage::SessionStoreV2::new_with_root_child_budget(
                home.to_path_buf(),
                bamboo_storage::RootChildBudget {
                    max_descendants: config_value.subagents().max_descendants_per_root,
                    max_active: config_value.subagents().max_admitted_per_root,
                    max_births: config_value.subagents().max_child_births_per_root,
                    max_activations: config_value.subagents().max_child_activations_per_root,
                },
            )
            .await
            .unwrap(),
        );
        let storage: Arc<dyn Storage> = store.clone();
        let locked = Arc::new(bamboo_storage::LockedSessionStore::new(storage.clone()));
        let inbox: Arc<dyn SessionInboxPort> = Arc::new(bamboo_storage::FileSessionInbox::new(
            store.clone(),
            bamboo_domain::SessionInboxLimits::default(),
        ));
        let router = crate::SessionActivationRouter::new();
        router.set_inbox(inbox.clone());
        let activation: Arc<dyn SessionActivationPort> = router.clone();
        let messenger = Arc::new(crate::SessionMessenger::new(
            storage.clone(),
            inbox.clone(),
            activation,
        ));
        config_value.provider = "local-test".into();
        // A stale discovery path must not implicitly start Worker IPC.
        config_value.subagents_mut().fabric_dir = Some(
            home.join("forbidden-worker-fabric")
                .to_string_lossy()
                .into(),
        );
        assert!(!super::super::runtime::requires_legacy_child_runtime(
            &config_value
        ));
        let runner = Arc::new(LocalTaskChildRunner::new(
            &config_value,
            Some(ceiling),
            None,
        ));
        let config = Arc::new(RwLock::new(config_value));
        let registry = Arc::new(bamboo_llm::ProviderRegistry::new(
            HashMap::from([("local-test".to_string(), provider.clone())]),
            "local-test".to_string(),
        ));
        let provider_router = Arc::new(ProviderModelRouter::new(registry.clone()));
        let metrics = bamboo_metrics::MetricsCollector::spawn(
            Arc::new(bamboo_metrics::SqliteMetricsStorage::new(
                home.join("metrics.db"),
            )),
            7,
        );
        let agent = Agent::builder()
            .storage(storage.clone())
            .persistence(locked.clone())
            .session_inbox(inbox.clone())
            .activation_router(router.clone())
            .session_messenger(messenger.clone())
            .attachment_reader(store.clone())
            .skill_manager(Arc::new(bamboo_skills::SkillManager::new()))
            .metrics_collector(metrics)
            .config(config.clone())
            .provider(provider)
            .default_tools(tools.clone())
            .build()
            .unwrap();
        let sessions_cache: crate::SessionCache = Arc::default();
        let agent = Arc::new(if owned_root {
            let persistence = crate::SessionRepository::new(
                sessions_cache.clone(),
                store.clone(),
                locked.clone(),
            )
            .with_root_actor_directory(store.clone());
            agent.with_execution_persistence(Arc::new(persistence))
        } else {
            agent
        });
        runner.set_local_task_runtime(Some(LocalTaskRuntime {
            agent: agent.clone(),
            tools: tools.clone(),
            provider_router: Some(provider_router.clone()),
            app_data_dir: Some(home.to_path_buf()),
            sessions_cache: sessions_cache.clone(),
        }));
        runner.set_actor_directory_store(Some(store.clone()));
        runner.set_session_inbox_runtime(Some(SessionInboxRuntimeBinding {
            router: router.clone(),
            inbox: inbox.clone(),
            storage: storage.clone(),
            persistence: locked.clone(),
            parent_question_lock: Some(locked.clone()),
        }));
        let parent = match store.load_session(parent_id).await.unwrap() {
            Some(parent) => parent,
            None => {
                let parent = Session::new(parent_id, MODEL);
                store.save_session(&parent).await.unwrap();
                parent
            }
        };
        let (parent_tx, parent_events) = broadcast::channel(256);
        let root_account_sink = owned_root
            .then(|| crate::events::AccountEventSink::new(home.join("account-events")).unwrap());
        let ctx = crate::execution::SpawnContext {
            agent: agent.clone(),
            tools: tools.clone(),
            sessions_cache,
            agent_runners: Arc::new(RwLock::new(HashMap::new())),
            session_event_senders: Arc::new(RwLock::new(HashMap::from([(
                parent_id.to_string(),
                parent_tx,
            )]))),
            external_child_runner: runner.clone(),
            provider_router: Some(provider_router.clone()),
            app_data_dir: Some(home.to_path_buf()),
            completion_handler: None,
            child_run_launch_hook: None,
            account_feed_inbox: root_account_sink.as_ref().map(|sink| sink.inbox()),
        };
        let coordinator = crate::ChildCompletionCoordinator::new(
            storage,
            locked,
            ctx.sessions_cache.clone(),
            ctx.agent_runners.clone(),
            ctx.session_event_senders.clone(),
            agent,
            config.clone(),
            registry,
            provider_router,
            home.to_path_buf(),
            ctx.account_feed_inbox.clone(),
        );
        let coordinator = Arc::new(match root_account_sink {
            Some(sink) => coordinator.with_root_account_sink(sink),
            None => coordinator,
        });
        coordinator.set_root_tools(tools).await;
        let scheduler = Arc::new(crate::execution::SpawnScheduler::new(ctx.clone()));
        coordinator.set_spawn_scheduler(&scheduler).await;
        router.set_spawner(coordinator.clone()).await;
        Self {
            home: home.to_path_buf(),
            parent,
            store,
            inbox,
            router,
            messenger,
            runner,
            ctx,
            config,
            parent_events,
            coordinator,
            _scheduler: scheduler,
        }
    }

    async fn child(&self, suffix: &str, prompt: &str) -> Session {
        self.child_of(&self.parent, suffix, prompt).await
    }

    async fn child_of(&self, parent: &Session, suffix: &str, prompt: &str) -> Session {
        let mut child =
            Session::new_child_of(format!("{}-{suffix}", parent.id), parent, MODEL, suffix);
        child.set_last_run_status("queued");
        child.add_message(Message::system("Complete the current task briefly."));
        child.add_message(Message::user(prompt));
        self.store.save_session(&child).await.unwrap();
        child
    }

    async fn launch(&self, child: &Session) -> Result<(), String> {
        crate::sdk::spawn::run_child_spawn(
            self.ctx.clone(),
            SpawnJob {
                parent_session_id: child.parent_session_id.as_ref().unwrap().clone(),
                child_session_id: child.id.clone(),
                model: MODEL.into(),
                disabled_tools: None,
            },
        )
        .await
    }

    async fn assert_retryable_admission_refusal(&self, child: &Session) {
        assert!(self.router.current_run_id(&child.id).await.is_none());
        let saved = self.store.load_session(&child.id).await.unwrap().unwrap();
        assert_eq!(saved.last_run_status(), child.last_run_status());
        assert!(saved.host_run_id().is_none());
        match self.store.inspect_actor(&child.id).await {
            Ok(observed) => assert!(observed.activation.is_none()),
            Err(ActorDirectoryError::NotFound(_)) => {}
            Err(error) => panic!("failed to inspect refused Child: {error}"),
        }
    }

    async fn child_events(&self, child: &Session) -> broadcast::Receiver<AgentEvent> {
        crate::execution::get_or_create_event_sender(&self.ctx.session_event_senders, &child.id)
            .await
            .subscribe()
    }

    async fn completion(&mut self) -> (String, String, Option<String>) {
        tokio::time::timeout(WAIT, async {
            loop {
                match self.parent_events.recv().await.unwrap() {
                    AgentEvent::SubAgentCompleted {
                        parent_session_id,
                        child_session_id,
                        status,
                        error,
                    } => {
                        assert_eq!(parent_session_id, self.parent.id);
                        return (child_session_id, status, error);
                    }
                    AgentEvent::SubAgentEvent { .. } => {
                        panic!("native Child tokens must not be copied into Root history")
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("production spawn must publish a durable completion")
    }

    async fn assert_terminal(&self, child: &Session, status: &str) -> Session {
        // Reopen the canonical store to avoid accepting an in-memory cache as
        // persistence or a synthesized lifecycle event as actual completion.
        let reopened = bamboo_storage::SessionStoreV2::new(self.home.clone())
            .await
            .unwrap();
        let saved = reopened.load_session(&child.id).await.unwrap().unwrap();
        assert_eq!(saved.created_at, child.created_at);
        assert_eq!(saved.parent_created_at, Some(self.parent.created_at));
        assert_eq!(
            saved.parent_session_id.as_deref(),
            Some(self.parent.id.as_str())
        );
        assert_eq!(saved.root_session_id, self.parent.id);
        assert_eq!(saved.last_run_status().as_deref(), Some(status));
        assert_eq!(
            saved
                .metadata
                .get("runtime.local_task.state")
                .map(String::as_str),
            Some("stopped")
        );
        let instance = &saved.metadata["runtime.local_task.instance"];
        uuid::Uuid::parse_str(instance)
            .expect("only a joined task/resource drain stamps a stop instance");
        assert_eq!(
            saved.metadata["runtime.local_task.child_birth"],
            child.created_at.to_rfc3339()
        );
        chrono::DateTime::parse_from_rfc3339(&saved.metadata["runtime.local_task.observed_at"])
            .unwrap();
        assert!(!saved.metadata.contains_key("runtime.local_task.reason"));
        let actor = reopened.inspect_actor(&child.id).await.unwrap();
        assert!(actor.actor.matches_session(&saved));
        assert_eq!(actor.actor.ancestor_observations.len(), 1);
        assert_eq!(
            actor.actor.ancestor_observations[0].session_created_at,
            self.parent.created_at
        );
        assert_eq!(
            actor.actor.placement_intent,
            Some(bamboo_domain::ActorPlacementIntent::Local)
        );
        let activation = actor.activation.unwrap();
        let expected = match status {
            "completed" => ActorActivationStatus::Succeeded,
            "cancelled" => ActorActivationStatus::Cancelled,
            "error" | "timeout" => ActorActivationStatus::Failed,
            other => panic!("unsupported expected terminal {other}"),
        };
        assert_eq!(activation.status, expected);
        assert!(activation.started_at.is_some());
        assert!(activation.finished_at.is_some());
        assert!(
            activation.placement_ref.is_none(),
            "a Tokio task has no Worker placement lease"
        );
        assert_eq!(
            actor.actor.state,
            if expected == ActorActivationStatus::Failed {
                ActorLogicalState::Failed
            } else {
                ActorLogicalState::Cold
            }
        );
        let source = crate::execution::ChildCompletionSource::from_committed_session(&saved)
            .expect("terminal history must carry its committed, read-back completion source");
        assert_eq!(source.activation_run_id, activation.run_id);
        assert_eq!(source.child_created_at, child.created_at);
        assert_eq!(source.status, status);
        assert!(self.router.current_run_id(&child.id).await.is_none());
        assert!(!self
            .ctx
            .agent_runners
            .read()
            .await
            .get(&child.id)
            .is_some_and(|runner| matches!(runner.status, crate::execution::AgentStatus::Running)));
        assert!(lock(&self.runner.executions).get(&child.id).is_none());
        self.assert_no_worker_artifacts();
        saved
    }

    fn assert_no_worker_artifacts(&self) {
        for name in [
            "broker",
            "broker.json",
            "forbidden-worker-fabric",
            ".broker-maildir-identity-v1",
        ] {
            assert!(
                !self.home.join(name).exists(),
                "native execution started forbidden {name}"
            );
        }
    }
}

fn root_id() -> String {
    format!("local-task-test-{}", uuid::Uuid::new_v4())
}

#[tokio::test]
async fn terminal_runtime_native_preparation_refusal_does_not_create_ownerless_host_run() {
    let home = tempfile::tempdir().unwrap();
    let mut control = ProviderControl::new();
    let harness = Harness::open(home.path(), &root_id(), control.provider.clone(), 1).await;
    let child = harness.child("refused", "must not enter a provider").await;
    let before = serde_json::to_value(
        harness
            .store
            .load_session(&child.id)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    harness.runner.shutdown().await.unwrap();
    let error = harness.launch(&child).await.unwrap_err();
    assert!(error.contains("shutting down"), "{error}");
    let reopened = bamboo_storage::SessionStoreV2::new(home.path().into())
        .await
        .unwrap();
    let current = reopened.load_session(&child.id).await.unwrap().unwrap();
    assert!(current.host_run_id().is_none());
    assert_eq!(serde_json::to_value(&current).unwrap(), before);
    assert!(matches!(
        control.calls.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert!(lock(&harness.runner.executions).is_empty());
    assert!(crate::execution::ChildCompletionSource::from_committed_session(&current).is_none());
    harness.assert_no_worker_artifacts();
}

#[tokio::test]
async fn native_root_admission_waiters_reuse_released_capacity_in_order() {
    let gates = RootChildAdmissions {
        waits: watch::channel(HashMap::new()).0,
        limit: 1,
        wait: Some(WAIT),
        gates: Mutex::new(HashMap::new()),
    };
    let token = CancellationToken::new();
    let held = gates.acquire("tree", &token).await.unwrap();
    let cancelled = CancellationToken::new();
    let abandoned = gates.acquire("tree", &cancelled);
    tokio::pin!(abandoned);
    assert!(futures::poll!(&mut abandoned).is_pending());
    cancelled.cancel();
    assert!(matches!(
        abandoned.await,
        Err(ChildPreparationError::RootWaitCancelled)
    ));
    let first = gates.acquire("tree", &token);
    let second = gates.acquire("tree", &token);
    tokio::pin!(first, second);
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    let other = gates.acquire("other", &token).await.unwrap();
    drop(held);
    let next = first.await.unwrap();
    assert!(futures::poll!(&mut second).is_pending());
    drop(next);
    drop(second.await.unwrap());
    drop(other);
    let bounded = RootChildAdmissions {
        waits: watch::channel(HashMap::new()).0,
        limit: 1,
        wait: Some(Duration::from_millis(5)),
        gates: Mutex::new(HashMap::new()),
    };
    let held = bounded.acquire("tree", &token).await.unwrap();
    assert!(matches!(
        bounded.acquire("tree", &token).await,
        Err(ChildPreparationError::RootAdmissionLimit)
    ));
    drop(held);
    drop(bounded.acquire("tree", &token).await.unwrap());
}

async fn announce_launch(
    harness: &Harness,
    scheduler: &crate::execution::SpawnScheduler,
    child: &mut Session,
) -> u64 {
    child.set_last_run_status("pending");
    let generation = child.advance_child_launch_generation().unwrap();
    child.mark_child_auto_run_launch_intent();
    harness.store.save_session(child).await.unwrap();
    let bamboo_domain::AdmissionCommit::Committed(reservation) =
        scheduler.reserve_queue_capacity(None).await.unwrap()
    else {
        panic!("the real scheduler must reserve a queue entry for the pending Child");
    };
    assert!(matches!(
        reservation
            .with_child_startup(child)
            .enqueue_announced_for_generation_revalidated(
                SpawnJob {
                    parent_session_id: child.parent_session_id.clone().unwrap(),
                    child_session_id: child.id.clone(),
                    model: MODEL.into(),
                    disabled_tools: None,
                },
                None,
                Some(generation),
                None,
                Ok(()),
            )
            .await
            .unwrap(),
        bamboo_domain::AdmissionCommit::Committed(())
    ));
    generation
}

async fn wait_for_root_admission(gates: &RootChildAdmissions, child: &Session) {
    let mut waits = gates.waits.subscribe();
    let key = root_wait_key(child);
    tokio::time::timeout(WAIT, waits.wait_for(|pending| pending.contains_key(&key)))
        .await
        .expect("Child must queue behind the busy Root")
        .unwrap();
}

#[tokio::test]
async fn native_root_admission_parent_cancels_only_the_waiting_generation() {
    let home = tempfile::tempdir().unwrap();
    let mut control = ProviderControl::new();
    let mut config = Config::default();
    config.subagents_mut().max_admitted_per_root = std::num::NonZeroU32::new(1);
    let mut harness = Harness::open_configured(
        home.path(),
        &root_id(),
        control.provider.clone(),
        config,
        Arc::new(EmptyTools),
        Arc::new(EmptyCeiling),
        false,
    )
    .await;
    let mut child = harness.child("waiting", "must not execute").await;
    let gates = harness.runner.root_admissions.as_ref().unwrap();
    let held = gates
        .acquire(&harness.parent.id, &CancellationToken::new())
        .await
        .unwrap();
    let generation = announce_launch(&harness, &harness._scheduler, &mut child).await;
    wait_for_root_admission(gates, &child).await;

    let mut successor = child.clone();
    successor.advance_child_launch_generation().unwrap();
    successor.mark_child_auto_run_launch_intent();
    {
        let unmatched = harness.runner.cancel_native_root_wait(&successor);
        tokio::pin!(unmatched);
        assert!(futures::poll!(&mut unmatched).is_pending());
    }
    let guard = tokio::time::timeout(
        WAIT,
        harness._scheduler.lock_child_launch_for_cancel(&child.id),
    )
    .await
    .expect("parent cancellation must interrupt the busy Root wait");
    assert!(gates.waits.borrow().is_empty());
    drop(guard);
    let (id, status, _) = harness.completion().await;
    assert_eq!(id, child.id);
    assert_eq!(status, "cancelled");
    let saved = harness.store.load_session(&id).await.unwrap().unwrap();
    assert!(saved.is_child_launch_cancelled(generation));
    assert!(saved.host_run_id().is_none());
    assert!(harness.router.current_run_id(&id).await.is_none());
    assert!(matches!(
        control.calls.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    drop(held);
    harness.runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn native_root_admission_hands_one_slot_to_the_next_child_by_default() {
    let home = tempfile::tempdir().unwrap();
    let mut control = ProviderControl::new();
    let mut config = Config::default();
    config.subagents_mut().max_concurrent = Some(2);
    config.subagents_mut().max_admitted_per_root = std::num::NonZeroU32::new(1);
    let mut harness = Harness::open_configured(
        home.path(),
        &root_id(),
        control.provider.clone(),
        config,
        Arc::new(EmptyTools),
        Arc::new(EmptyCeiling),
        false,
    )
    .await;
    let mut first = harness.child("one", "first assignment").await;
    let mut second = harness.child("two", "second assignment").await;
    announce_launch(&harness, &harness._scheduler, &mut first).await;
    let held = control.next().await;
    assert!(held.sees("first assignment"));
    announce_launch(&harness, &harness._scheduler, &mut second).await;
    let gates = harness.runner.root_admissions.as_ref().unwrap();
    wait_for_root_admission(gates, &second).await;
    assert!(matches!(
        control.calls.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    // A later sibling must stay FIFO, but a different Root must start
    // before this Root releases its only slot.
    let mut third = harness.child("three", "third assignment").await;
    announce_launch(&harness, &harness._scheduler, &mut third).await;
    let independent = Session::new(root_id(), MODEL);
    harness.store.save_session(&independent).await.unwrap();
    let mut other = harness
        .child_of(&independent, "other", "independent task")
        .await;
    announce_launch(&harness, &harness._scheduler, &mut other).await;
    let other_call = control.next().await;
    assert!(other_call.sees("independent task"));
    other_call.complete("independent finished");
    held.complete("first finished");
    let next = control.next().await;
    assert!(next.sees("second assignment"));
    next.complete("second finished");
    let last = control.next().await;
    assert!(last.sees("third assignment"));
    last.complete("third finished");
    for child in [&first, &second, &third] {
        let (id, status, error) = harness.completion().await;
        assert_eq!(id, child.id);
        assert_eq!(status, "completed", "{error:?}");
    }
    assert_eq!(control.provider.peak.load(Ordering::SeqCst), 2);
    harness.runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn native_root_admission_stops_new_activations_after_credits_are_spent() {
    let home = tempfile::tempdir().unwrap();
    let mut control = ProviderControl::new();
    let mut config = Config::default();
    config.subagents_mut().max_child_activations_per_root = std::num::NonZeroU32::new(1);
    let mut harness = Harness::open_configured(
        home.path(),
        &root_id(),
        control.provider.clone(),
        config,
        Arc::new(EmptyTools),
        Arc::new(EmptyCeiling),
        false,
    )
    .await;
    let first = harness.child("one", "first").await;
    let second = harness.child("two", "second").await;
    harness.launch(&first).await.unwrap();
    control.next().await.complete("done");
    let (id, status, _) = harness.completion().await;
    assert_eq!((id, status), (first.id, "completed".into()));
    let error = harness.launch(&second).await.unwrap_err();
    assert!(
        error.contains("cumulative Child activation budget"),
        "{error}"
    );
    harness.assert_retryable_admission_refusal(&second).await;
    assert!(matches!(
        control.calls.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    harness.runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn native_root_admission_groups_nested_children_and_refuses_retryably() {
    let home = tempfile::tempdir().unwrap();
    let mut control = ProviderControl::new();
    let mut config = Config::default();
    config.subagents_mut().max_concurrent = Some(2);
    config.subagents_mut().max_admitted_per_root = std::num::NonZeroU32::new(1);
    config.subagents_mut().root_admission_wait_ms = Some(0);
    let mut harness = Harness::open_configured(
        home.path(),
        &root_id(),
        control.provider.clone(),
        config,
        Arc::new(EmptyTools),
        Arc::new(EmptyCeiling),
        false,
    )
    .await;
    harness.ctx.external_child_runner = Arc::new(
        super::super::runtime::CompositeExternalChildRunner::new(vec![harness.runner.clone()]),
    );
    let (notices, mut received_notice) = mpsc::unbounded_channel();
    harness.ctx.child_run_launch_hook = Some(Arc::new(StartupNotice(notices)));
    let before = harness.runner.admission.available_permits();
    let first = harness.child("one", "root A task one").await;
    let second = harness.child("two", "root A task two").await;
    let reserved = harness.child("remote-reserved", "remote task").await;
    let now = chrono::Utc::now();
    let remote = harness
        .store
        .claim_activation(&ActorActivationClaim {
            actor_id: reserved.id,
            run_id: "remote-budget-run".into(),
            lease_owner: "remote-host".into(),
            lease_expires_at: now + chrono::Duration::minutes(1),
            inbox_generation: 0,
            placement_ref: Some(bamboo_domain::ActorPlacementRef {
                class: bamboo_domain::ActorPlacementClass::Remote,
                lease_id: "remote-budget-slot".into(),
                slot_epoch: Some(1),
            }),
            now,
        })
        .await
        .unwrap();
    let error = harness.launch(&first).await.unwrap_err();
    assert!(error.contains("has reached its native Child admission limit"));
    harness.assert_retryable_admission_refusal(&first).await;
    assert_eq!(
        received_notice.try_recv().unwrap(),
        (
            first.id.clone(),
            crate::execution::spawn::ROOT_CHILD_ADMISSION_LIMIT_MESSAGE,
        )
    );
    harness
        .store
        .finish_activation_observed(
            &remote.fence(),
            chrono::Utc::now(),
            bamboo_domain::ActorActivationFinish::Cancelled,
        )
        .await
        .unwrap();

    let (active, refused, error) =
        match tokio::join!(harness.launch(&first), harness.launch(&second)) {
            (Ok(()), Err(error)) => (&first, &second, error),
            (Err(error), Ok(())) => (&second, &first, error),
            other => panic!("exactly one Root A activation may start: {other:?}"),
        };
    assert!(
        error.contains("has reached its native Child admission limit"),
        "{error}"
    );
    assert!(!error.contains("outcome is unconfirmed"), "{error}");
    harness.assert_retryable_admission_refusal(refused).await;
    assert_eq!(
        received_notice.try_recv().unwrap(),
        (
            refused.id.clone(),
            crate::execution::spawn::ROOT_CHILD_ADMISSION_LIMIT_MESSAGE,
        )
    );
    while let Ok(event) = harness.parent_events.try_recv() {
        assert!(
            !matches!(event, AgentEvent::Error { .. }),
            "a retryable admission refusal must leave the Root stream open"
        );
    }
    let held = control.next().await;
    assert!(held.sees(&active.messages.last().unwrap().content));

    let nested = harness
        .child_of(active, "nested", "root A nested task")
        .await;
    assert_eq!(nested.root_session_id, harness.parent.id);
    let error = harness.launch(&nested).await.unwrap_err();
    assert!(
        error.contains("has reached its native Child admission limit"),
        "{error}"
    );
    harness.assert_retryable_admission_refusal(&nested).await;
    assert!(matches!(
        control.calls.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));

    let other_root = Session::new(root_id(), MODEL);
    harness.store.save_session(&other_root).await.unwrap();
    let independent = harness
        .child_of(&other_root, "independent", "root B task")
        .await;
    harness.launch(&independent).await.unwrap();
    let other_call = control.next().await;
    assert!(other_call.sees("root B task"));
    assert_eq!(control.provider.peak.load(Ordering::SeqCst), 2);

    other_call.complete("Root B completed");
    harness.ctx.agent_runners.read().await[&active.id]
        .cancel_token
        .cancel();
    tokio::time::timeout(WAIT, async {
        while harness.runner.admission.available_permits() != before {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("both owners must release admission after actual finalization");
    harness.assert_terminal(active, "cancelled").await;
    drop(held);

    harness.launch(refused).await.unwrap();
    let retry = control.next().await;
    assert!(retry.sees(&refused.messages.last().unwrap().content));
    retry.complete("Root A retry completed");
    let (completed, status, _) = harness.completion().await;
    assert_eq!((completed, status), (active.id.clone(), "cancelled".into()));
    let (completed, status, error) = harness.completion().await;
    assert_eq!(
        (completed, status, error),
        (refused.id.clone(), "completed".into(), None)
    );
    harness.assert_terminal(refused, "completed").await;
    harness.runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn production_local_task_completes_in_host_and_commits_history_before_parent_end() {
    let home = tempfile::tempdir().unwrap();
    let mut control = ProviderControl::new();
    let mut harness = Harness::open(home.path(), &root_id(), control.provider.clone(), 2).await;
    let child = harness.child("single", "single native task").await;
    // A common observation bus records the actual publication order, rather
    // than comparing two receivers after asynchronous storage reads. Neither
    // the production publishers nor the canonical persistence are replaced.
    let mut events = {
        let mut senders = harness.ctx.session_event_senders.write().await;
        let sender = senders[&harness.parent.id].clone();
        senders.insert(child.id.clone(), sender.clone());
        sender.subscribe()
    };
    harness.launch(&child).await.unwrap();
    let call = control.next().await;
    assert_eq!(call.process_id, std::process::id());
    assert!(call.sees("single native task"));
    let running = harness.store.inspect_actor(&child.id).await.unwrap();
    assert_eq!(running.actor.state, ActorLogicalState::Active);
    assert_eq!(
        running.activation.unwrap().status,
        ActorActivationStatus::Running
    );
    assert!(harness.runner.try_hold_for_update().unwrap().is_none());
    call.complete("native result");
    tokio::time::timeout(WAIT, async {
        let mut complete = false;
        let mut committed = false;
        loop {
            match events.recv().await.unwrap() {
                AgentEvent::Complete { .. } => complete = true,
                AgentEvent::SessionHistoryCommitted { session_id } => {
                    assert_eq!(session_id, child.id);
                    assert!(complete, "Agent end must precede durable history publication");
                    committed = true;
                }
                AgentEvent::SubAgentCompleted { child_session_id, .. } => {
                    assert_eq!(child_session_id, child.id);
                    assert!(committed, "history commit barrier must precede parent completion on the same publication sequence");
                    break;
                }
                _ => {}
            }
        }
    })
    .await
    .expect("ordered production completion publication");
    let (id, status, error) = harness.completion().await;
    assert_eq!(id, child.id);
    assert_eq!(status, "completed", "{error:?}");
    let saved = harness.assert_terminal(&child, "completed").await;
    assert_eq!(
        saved
            .messages
            .iter()
            .filter(|m| m.role == Role::Assistant && m.content == "native result")
            .count(),
        1
    );
    let source = crate::execution::ChildCompletionSource::from_committed_session(&saved).unwrap();
    assert_eq!(
        source.result(&saved, &harness.parent).as_deref(),
        Some("native result")
    );
    let root = harness
        .store
        .load_session(&harness.parent.id)
        .await
        .unwrap()
        .unwrap();
    assert!(root
        .messages
        .iter()
        .all(|message| message.content != "native result"));
    harness.runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn production_local_tasks_are_isolated_and_enforce_configured_concurrency() {
    let home = tempfile::tempdir().unwrap();
    let mut control = ProviderControl::new();
    let mut harness = Harness::open(home.path(), &root_id(), control.provider.clone(), 2).await;
    let a = harness.child("a", "private input a").await;
    let b = harness.child("b", "private input b").await;
    let c = harness.child("c", "private input c").await;
    harness.launch(&a).await.unwrap();
    let first = control.next().await;
    harness.launch(&b).await.unwrap();
    let second = control.next().await;
    assert!(first.sees("private input a") && !first.sees("private input b"));
    assert!(second.sees("private input b") && !second.sees("private input a"));
    harness.launch(&c).await.unwrap();
    assert_eq!(harness.runner.concurrency.available_permits(), 0);
    assert!(matches!(
        control.calls.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    first.complete("private result a");
    let third = control.next().await;
    assert!(third.sees("private input c"));
    assert!(!third.sees("private input a") && !third.sees("private input b"));
    second.complete("private result b");
    third.complete("private result c");
    let mut completed = std::collections::BTreeSet::new();
    for _ in 0..3 {
        let (id, status, error) = harness.completion().await;
        assert_eq!(status, "completed", "{error:?}");
        assert!(completed.insert(id), "duplicate terminal completion");
    }
    assert_eq!(
        completed,
        [a.id.clone(), b.id.clone(), c.id.clone()]
            .into_iter()
            .collect()
    );
    for (child, own, foreign) in [
        (&a, "private result a", "private result b"),
        (&b, "private result b", "private result c"),
        (&c, "private result c", "private result a"),
    ] {
        let saved = harness.assert_terminal(child, "completed").await;
        assert!(saved.messages.iter().any(|message| message.content == own));
        assert!(saved
            .messages
            .iter()
            .all(|message| message.content != foreign));
    }
    assert_eq!(control.provider.peak.load(Ordering::SeqCst), 2);
    assert_eq!(control.provider.active.load(Ordering::SeqCst), 0);
    harness.runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn production_local_task_cancellation_waits_for_owned_execution_and_persists_cancelled() {
    let home = tempfile::tempdir().unwrap();
    let mut control = ProviderControl::new();
    let mut harness = Harness::open(home.path(), &root_id(), control.provider.clone(), 1).await;
    let child = harness.child("cancel", "cancel this native task").await;
    let mut events = harness.child_events(&child).await;
    harness.launch(&child).await.unwrap();
    let call = control.next().await;
    let cancel = harness.ctx.agent_runners.read().await[&child.id]
        .cancel_token
        .clone();
    cancel.cancel();
    // Allow the controlled provider boundary to unwind. A cancel request alone
    // is never asserted to be the durable proof that a task has stopped.
    let _ = call
        .reply
        .send(ProviderReply::Complete("late response".into()));
    let (id, status, error) = harness.completion().await;
    assert_eq!(id, child.id);
    assert_eq!(status, "cancelled", "{error:?}");
    let stopped = harness.assert_terminal(&child, "cancelled").await;
    assert!(stopped
        .messages
        .iter()
        .all(|message| !message.content.contains("late response")));
    let root = harness
        .store
        .load_session(&harness.parent.id)
        .await
        .unwrap()
        .unwrap();
    assert!(root
        .messages
        .iter()
        .all(|message| !message.content.contains("late response")));
    while let Ok(event) = events.try_recv() {
        assert!(
            !serde_json::to_string(&event)
                .unwrap()
                .contains("late response"),
            "cancelled provider output must not leak into observable Child events"
        );
    }
    assert_eq!(control.provider.active.load(Ordering::SeqCst), 0);
    harness.runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn native_total_timeout_reports_unknown_stop_with_a_verified_sibling() {
    assert_native_total_timeout_notice(true).await;
}

#[tokio::test]
async fn native_total_timeout_notice_wakes_the_sole_waiter_and_preserves_expiry() {
    assert_native_total_timeout_notice(false).await;
}

async fn assert_native_total_timeout_notice(with_sibling: bool) {
    use bamboo_domain::{
        ActorActivationFinish, AgentRuntimeState, AgentStatusState, ChildWaitPolicy,
        CommittedChildWaitExpiry, SuspensionState, WaitingForChildrenState,
    };
    use chrono::{DateTime, Utc};

    let home = tempfile::tempdir().unwrap();
    let physical_home = home.path().canonicalize().unwrap();
    let mut control = ProviderControl::new();
    let mut config = Config::default();
    config.subagents_mut().max_concurrent = Some(2);
    let mut harness = Harness::open_configured(
        &physical_home,
        &root_id(),
        control.provider.clone(),
        config,
        Arc::new(EmptyTools),
        Arc::new(EmptyCeiling),
        true,
    )
    .await;
    let admission_before = harness.runner.admission.available_permits();
    let mut child = harness
        .child("timed-out", "work before the watchdog fires")
        .await;
    child
        .metadata
        .insert("child_watchdog.max_total_secs".into(), "5".into());
    child
        .metadata
        .insert("child_watchdog.check_interval_secs".into(), "1".into());
    harness.store.save_session(&child).await.unwrap();
    let healthy = if with_sibling {
        Some(
            harness
                .child("healthy", "finish independently of the timed-out Child")
                .await,
        )
    } else {
        None
    };

    let mut root = harness.parent.clone();
    root.title_generated = true;
    root.add_message(Message::user("Follow up on the child task."));
    harness.store.save_session(&root).await.unwrap();
    let root_run = uuid::Uuid::new_v4().to_string();
    let mut prior = harness
        .ctx
        .agent
        .persistence()
        .bind_root_actor_execution(&root, &root_run)
        .await
        .unwrap()
        .unwrap();
    let mut runtime = AgentRuntimeState::new(&root.id);
    let wait = WaitingForChildrenState::for_children(
        std::iter::once(child.id.clone())
            .chain(healthy.iter().map(|child| child.id.clone()))
            .collect(),
        ChildWaitPolicy::All,
        Utc::now(),
    );
    runtime.status = AgentStatusState::Suspended;
    runtime.suspension = Some(SuspensionState {
        reason: "waiting_for_children".into(),
        suspended_at: wait.registered_at,
        resumable: true,
        hook_point: Some("AfterToolExecution".into()),
    });
    runtime.waiting_for_children = Some(wait.clone());
    root.agent_runtime_state = Some(runtime);
    root.set_last_run_status("suspended");
    root.metadata.insert(
        "runtime.suspend_reason".into(),
        "waiting_for_children".into(),
    );
    prior
        .persistence
        .save_runtime_session(&mut root)
        .await
        .unwrap();
    prior
        .directory
        .finish_root_activation_observed(
            &prior.owner,
            Utc::now(),
            ActorActivationFinish::Succeeded,
            None,
        )
        .await
        .unwrap();
    prior.disarm_abandonment();

    harness.launch(&child).await.unwrap();
    let timed_out_call = control.next().await;
    let run_id = harness.router.current_run_id(&child.id).await.unwrap();
    let execution = harness.runner.execution(&child, &run_id).unwrap();
    execution
        .resources
        .record_unconfirmed("owned resource stop is unknown after timeout");
    let cancel = harness.ctx.agent_runners.read().await[&child.id]
        .cancel_token
        .clone();
    tokio::time::timeout(WAIT, cancel.cancelled())
        .await
        .expect("the actual total-runtime watchdog cancels the active request");
    let _ = timed_out_call
        .reply
        .send(ProviderReply::Complete("unconfirmed child output".into()));
    tokio::time::timeout(WAIT, async {
        loop {
            let finished = lock(&harness.runner.coordinators)
                .iter()
                .all(|task| task.is_finished());
            if finished {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let before = harness
        .store
        .load_session(&child.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        before.metadata["runtime.local_task.state"],
        "stop_unconfirmed"
    );
    assert!(crate::execution::ChildCompletionSource::from_committed_session(&before).is_none());
    let healthy_call = if let Some(healthy) = healthy.as_ref() {
        harness.launch(healthy).await.unwrap();
        Some(control.next().await)
    } else {
        None
    };
    let observed_at =
        DateTime::parse_from_rfc3339(&before.metadata["runtime.local_task.observed_at"])
            .unwrap()
            .with_timezone(&Utc);
    let grace_check = observed_at + chrono::TimeDelta::seconds(61);
    harness
        .coordinator
        .sweep_child_wait_at_for_test(&root.id, wait.clone(), grace_check)
        .await;
    let still_waiting = harness.store.load_session(&root.id).await.unwrap().unwrap();
    assert_eq!(
        still_waiting
            .agent_runtime_state
            .unwrap()
            .waiting_for_children,
        Some(wait.clone())
    );
    assert_eq!(harness.inbox.inspect(&root.id).await.unwrap().pending, 0);

    let after_grace = observed_at + chrono::TimeDelta::seconds(121);
    let to_expiry = wait.timeout_at.unwrap();
    assert!(
        to_expiry > after_grace,
        "the normal wait lease has not expired"
    );
    harness
        .coordinator
        .sweep_child_wait_at_for_test(&root.id, wait.clone(), after_grace)
        .await;
    if let Some((healthy, healthy_call)) = healthy.zip(healthy_call) {
        assert_eq!(harness.inbox.inspect(&root.id).await.unwrap().pending, 1);
        assert!(
            control.calls.try_recv().is_err(),
            "the notice cannot wake a different wait or replace a Child outcome"
        );
        let saved_root = harness.store.load_session(&root.id).await.unwrap().unwrap();
        assert_eq!(
            saved_root.agent_runtime_state.unwrap().waiting_for_children,
            Some(wait.clone())
        );

        harness
            .coordinator
            .sweep_child_wait_at_for_test(&root.id, wait.clone(), after_grace)
            .await;
        assert_eq!(harness.inbox.inspect(&root.id).await.unwrap().pending, 1);
        let readiness = harness
            .inbox
            .inspect_wake_readiness(&root.id, Utc::now())
            .await
            .unwrap();
        assert!(
            readiness.ready.is_none(),
            "a queued observation has no wake permission"
        );

        healthy_call.complete("verified sibling result");
        let (completed, status, _) = harness.completion().await;
        assert_eq!(completed, healthy.id);
        assert_eq!(status, "completed");
        harness
            .coordinator
            .sweep_child_wait_at_for_test(&root.id, wait.clone(), after_grace)
            .await;
    }
    let turn = tokio::time::timeout(WAIT, control.calls.recv())
        .await
        .expect("the sole stop notice or a verified sibling must wake the parent before expiry")
        .unwrap();
    assert_eq!(
        turn.messages
            .iter()
            .any(|message| message.content.contains("verified sibling result")),
        with_sibling
    );
    assert_eq!(
        turn.messages
            .iter()
            .filter(|message| {
                message.content.contains("The Host could not confirm")
                    && message.content.contains(&child.id)
                    && message.content.contains("Check the child's current status")
            })
            .count(),
        1
    );
    assert!(!turn
        .messages
        .iter()
        .any(|message| message.content.contains("unconfirmed child output")));
    assert!(!turn
        .messages
        .iter()
        .any(|message| message.content.contains("The child wait expired")));
    turn.complete("Checking the remaining child before any replacement.");
    tokio::time::timeout(WAIT, async {
        loop {
            let actor = harness.store.inspect_actor(&root.id).await.unwrap();
            if actor.activation.is_some_and(|activation| {
                activation.run_id != root_run
                    && activation.status == ActorActivationStatus::Succeeded
            }) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the Root continuation settled");
    let saved_root = harness.store.load_session(&root.id).await.unwrap().unwrap();
    assert_eq!(
        saved_root.agent_runtime_state.unwrap().waiting_for_children,
        Some(wait.clone())
    );
    harness
        .coordinator
        .sweep_child_wait_at_for_test(
            &root.id,
            wait.clone(),
            after_grace + chrono::TimeDelta::seconds(122),
        )
        .await;
    assert_eq!(harness.inbox.inspect(&root.id).await.unwrap().pending, 0);
    assert!(
        control.calls.try_recv().is_err(),
        "a later sweep must not start another turn"
    );

    harness
        .coordinator
        .sweep_child_wait_at_for_test(
            &root.id,
            wait.clone(),
            to_expiry + chrono::TimeDelta::seconds(1),
        )
        .await;
    let expiry_turn = tokio::time::timeout(WAIT, control.calls.recv())
        .await
        .expect("the normal owned deadline still releases the wait")
        .unwrap();
    assert!(expiry_turn
        .messages
        .iter()
        .any(|message| message.content.contains("The child wait expired")));
    assert_eq!(
        expiry_turn
            .messages
            .iter()
            .filter(|message| {
                message.content.contains("The Host could not confirm")
                    && message.content.contains(&child.id)
            })
            .count(),
        1,
        "expiry must retain one historical diagnostic"
    );
    let cold = bamboo_storage::SessionStoreV2::new(physical_home)
        .await
        .unwrap();
    let saved_root = cold.load_session(&root.id).await.unwrap().unwrap();
    let receipt = CommittedChildWaitExpiry::from_session(&saved_root).unwrap();
    assert_eq!(receipt.expiry.wait, wait);
    assert!(saved_root
        .agent_runtime_state
        .unwrap()
        .waiting_for_children
        .is_none());
    let saved_child = cold.load_session(&child.id).await.unwrap().unwrap();
    assert_eq!(saved_child.metadata, before.metadata);
    assert_eq!(saved_child.last_run_status(), before.last_run_status());
    assert_eq!(
        harness.router.current_run_id(&child.id).await.as_deref(),
        Some(run_id.as_str())
    );
    assert!(lock(&execution.stop).is_none());
    assert_eq!(
        harness.runner.admission.available_permits(),
        admission_before - 1
    );

    expiry_turn.complete("Parent verified the remaining unknown.");
    tokio::time::timeout(WAIT, async {
        loop {
            if matches!(harness.parent_events.recv().await.unwrap(), AgentEvent::Token { content }
                if content == "Parent verified the remaining unknown.")
            {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert!(harness.runner.shutdown().await.is_err());
}

#[tokio::test]
async fn production_local_task_natural_completion_wins_late_cancel_without_poisoning_successor() {
    let home = tempfile::tempdir().unwrap();
    let mut control = ProviderControl::new();
    let mut harness = Harness::open(home.path(), &root_id(), control.provider.clone(), 1).await;
    let child = harness
        .child("completion-wins", "finish before late cancellation")
        .await;
    let mut events = harness.child_events(&child).await;
    harness.launch(&child).await.unwrap();
    let call = control.next().await;
    let run_id = harness.router.current_run_id(&child.id).await.unwrap();
    let execution = harness.runner.execution(&child, &run_id).unwrap();
    let cancel = harness.ctx.agent_runners.read().await[&child.id]
        .cancel_token
        .clone();

    // Hold a real owned task at the drain boundary. This makes publication
    // remain pending after the actual Agent Complete event without sleeping,
    // replacing the runner, or manufacturing any stop/completion proof.
    let (release_drain, drain_gate) = oneshot::channel();
    let drained_task = execution
        .resources
        .spawn_owned(async move {
            drain_gate.await.unwrap();
        })
        .unwrap();
    call.complete("natural completion won");
    tokio::time::timeout(WAIT, async {
        loop {
            if matches!(events.recv().await.unwrap(), AgentEvent::Complete { .. }) {
                break;
            }
        }
    })
    .await
    .expect("real Agent completion boundary");
    assert_eq!(
        harness.router.current_run_id(&child.id).await.as_deref(),
        Some(run_id.as_str())
    );
    assert!(
        lock(&execution.stop).is_none(),
        "publication still awaits the owned drain task"
    );
    cancel.cancel();
    while let Ok(event) = harness.parent_events.try_recv() {
        assert!(
            !matches!(event, AgentEvent::SubAgentCompleted { .. }),
            "late cancel cannot publish before the actual owned resource joins"
        );
    }
    release_drain.send(()).unwrap();
    tokio::time::timeout(WAIT, drained_task)
        .await
        .unwrap()
        .unwrap();
    let (id, status, error) = harness.completion().await;
    assert_eq!(id, child.id);
    assert_eq!(status, "completed", "{error:?}");
    let first = harness.assert_terminal(&child, "completed").await;
    assert_eq!(
        first
            .messages
            .iter()
            .filter(|m| m.content == "natural completion won")
            .count(),
        1
    );
    let first_source =
        crate::execution::ChildCompletionSource::from_committed_session(&first).unwrap();
    assert_eq!(first_source.activation_run_id, run_id);
    assert_eq!(
        first_source.result(&first, &harness.parent).as_deref(),
        Some("natural completion won")
    );

    // A subsequent real Inbox activation of the same logical Child must get a
    // fresh cancellation domain, preserve its previous answer, and finish once.
    let envelope =
        SessionMessageEnvelope::user_input(&child.id, "successor after late cancellation");
    let admission = harness.messenger.admit(envelope.clone()).await.unwrap();
    harness
        .messenger
        .prepare_activation(&admission)
        .await
        .unwrap();
    harness
        .router
        .reconcile_wake(&child.id, chrono::Utc::now())
        .await
        .unwrap();
    let successor = control.next().await;
    assert!(successor.sees("natural completion won"));
    let running = harness
        .store
        .load_session(&child.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(running.metadata["runtime.local_task.state"], "running");
    assert_ne!(running.metadata["runtime.local_task.run_id"], run_id);
    assert_eq!(
        running.metadata["runtime.local_task.child_birth"],
        child.created_at.to_rfc3339()
    );
    assert!(
        !running.metadata.contains_key("runtime.local_task.instance"),
        "a successor must not inherit an older stop proof"
    );
    assert!(!running.metadata.contains_key("runtime.local_task.reason"));
    assert_eq!(
        successor
            .messages
            .iter()
            .filter(|m| m.id == envelope.id.as_str())
            .count(),
        1
    );
    cancel.cancel();
    successor.complete("successor unaffected");
    let (id, status, error) = harness.completion().await;
    assert_eq!(id, child.id);
    assert_eq!(status, "completed", "{error:?}");
    let final_child = harness.assert_terminal(&child, "completed").await;
    for text in ["natural completion won", "successor unaffected"] {
        assert_eq!(
            final_child
                .messages
                .iter()
                .filter(|m| m.content == text)
                .count(),
            1
        );
    }
    let source =
        crate::execution::ChildCompletionSource::from_committed_session(&final_child).unwrap();
    assert_ne!(source.activation_run_id, first_source.activation_run_id);
    assert_eq!(
        source.result(&final_child, &harness.parent).as_deref(),
        Some("successor unaffected")
    );
    assert_eq!(
        harness
            .store
            .inspect_actor(&child.id)
            .await
            .unwrap()
            .actor
            .current_attempt,
        2
    );
    assert_eq!(harness.inbox.inspect(&child.id).await.unwrap().pending, 0);
    while let Ok(event) = harness.parent_events.try_recv() {
        assert!(
            !matches!(event, AgentEvent::SubAgentCompleted { .. }),
            "no duplicate terminal publication"
        );
    }
    assert!(matches!(
        control.calls.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    harness.runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn production_local_task_panic_quarantines_unknown_stop_and_preserves_healthy_sibling() {
    let home = tempfile::tempdir().unwrap();
    // Snapshot authority is rooted in a physical directory capability. macOS
    // tempfile paths can contain the /var alias; use the same canonical root
    // for the live Host and the independently reopened read-only projection.
    let physical_home = home.path().canonicalize().unwrap();
    let mut control = ProviderControl::new();
    let mut harness = Harness::open(&physical_home, &root_id(), control.provider.clone(), 2).await;
    let child = harness.child("panic", "panic inside native task").await;
    let admission_before = harness.runner.admission.available_permits();
    let mut child_events = harness.child_events(&child).await;
    harness.launch(&child).await.unwrap();
    let call = control.next().await;
    let execution = lock(&harness.runner.executions)
        .get(&child.id)
        .unwrap()
        .clone();
    let run_id = execution.owner.fence.run_id.clone();
    assert!(call.reply.send(ProviderReply::Panic).is_ok());
    // The coordinator genuinely exits, but a generic panic cannot prove that
    // every filesystem operation started by the Agent has stopped.
    tokio::time::timeout(WAIT, async {
        loop {
            let finished = {
                let coordinators = lock(&harness.runner.coordinators);
                !coordinators.is_empty() && coordinators.iter().all(|task| task.is_finished())
            };
            if finished {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("panic must reach the production quarantine boundary");
    let saved = harness
        .store
        .load_session(&child.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.last_run_status().as_deref(), Some("error"));
    assert!(saved
        .last_run_error()
        .as_deref()
        .is_some_and(|error| error.contains("unknown")));
    assert!(crate::execution::ChildCompletionSource::from_committed_session(&saved).is_none());
    assert!(!saved.metadata.contains_key("runtime.local_task.instance"));
    assert_eq!(
        saved
            .metadata
            .get("runtime.local_task.state")
            .map(String::as_str),
        Some("stop_unconfirmed")
    );
    assert_eq!(saved.metadata["runtime.local_task.run_id"], run_id);
    assert_eq!(
        saved.metadata["runtime.local_task.child_birth"],
        child.created_at.to_rfc3339()
    );
    assert_eq!(
        saved.metadata["runtime.local_task.reason"],
        "execution_stop_unconfirmed"
    );
    chrono::DateTime::parse_from_rfc3339(&saved.metadata["runtime.local_task.observed_at"])
        .unwrap();
    let reopened = bamboo_storage::SessionStoreV2::new(physical_home)
        .await
        .unwrap();
    let cold = reopened.load_session(&child.id).await.unwrap().unwrap();
    for key in LOCAL_TASK_OBSERVATION_KEYS {
        assert_eq!(
            saved.metadata.get(key),
            cold.metadata.get(key),
            "diagnostic must survive a cold canonical read"
        );
    }
    let snapshot = reopened
        .actor_subtree_snapshot_v2(
            ActorSnapshotPrincipal::host_owner(),
            &harness.parent.id,
            &harness.parent.id,
            ActorSnapshotLimits::default(),
        )
        .await
        .unwrap();
    let node = snapshot
        .nodes
        .iter()
        .find(|node| node.actor.actor_id == child.id)
        .unwrap();
    let diagnostic = node
        .local_task
        .as_ref()
        .expect("the production panic must reach the cold read-only projection");
    assert_eq!(diagnostic.state, PublicLocalTaskState::StopUnconfirmed);
    assert_eq!(
        diagnostic.reason,
        Some(PublicLocalTaskReason::ExecutionStopUnconfirmed)
    );
    assert_eq!(
        diagnostic.observed_at.unwrap().to_rfc3339(),
        saved.metadata["runtime.local_task.observed_at"]
    );
    assert_eq!(
        node.actor.activation.as_ref().unwrap().status,
        ActorActivationStatus::Running
    );
    assert!(
        diagnostic.lease_expires_at.unwrap() > chrono::Utc::now(),
        "explicit unknown is visible even while its exact Actor lease remains valid"
    );
    let repeated = execution.persist_stop_unconfirmed().await.unwrap();
    assert_eq!(
        repeated.metadata["runtime.local_task.observed_at"],
        saved.metadata["runtime.local_task.observed_at"],
        "replay must retain the first evidence timestamp"
    );
    assert_eq!(
        harness.runner.admission.available_permits(),
        admission_before - 1,
        "a quarantined coordinator exiting must not release admission"
    );
    assert!(lock(&execution.stop).is_none());
    assert_eq!(
        harness.router.current_run_id(&child.id).await.as_deref(),
        Some(run_id.as_str())
    );
    assert!(harness
        .router
        .register_run(&child.id, "must-not-replace-unconfirmed")
        .await
        .is_err());
    let actor = harness.store.inspect_actor(&child.id).await.unwrap();
    assert_eq!(
        actor.activation.unwrap().status,
        ActorActivationStatus::Running
    );
    assert_eq!(
        harness.runner.concurrency.available_permits(),
        1,
        "unknown-stop task must retain its concurrency capacity"
    );
    while let Ok(event) = harness.parent_events.try_recv() {
        assert!(
            !matches!(event, AgentEvent::SubAgentCompleted { .. }),
            "unconfirmed panic must not publish a terminal Child result"
        );
    }
    while let Ok(event) = child_events.try_recv() {
        assert!(
            !matches!(event, AgentEvent::SessionHistoryCommitted { .. }),
            "unconfirmed panic must not publish a final history barrier"
        );
    }
    let healthy = harness
        .child("after-panic", "healthy task after sibling panic")
        .await;
    harness.launch(&healthy).await.unwrap();
    control.next().await.complete("Host is still healthy");
    let (id, status, error) = harness.completion().await;
    assert_eq!(id, healthy.id);
    assert_eq!(status, "completed", "{error:?}");
    harness.assert_terminal(&healthy, "completed").await;
    assert_eq!(harness.runner.concurrency.available_permits(), 1);
    assert_eq!(
        harness.router.current_run_id(&child.id).await.as_deref(),
        Some(run_id.as_str())
    );
    assert!(harness
        .router
        .register_run(&child.id, "must-not-replace-unconfirmed")
        .await
        .is_err());
    assert!(harness
        .runner
        .shutdown()
        .await
        .unwrap_err()
        .contains("unconfirmed"));
}

#[tokio::test]
async fn local_child_time_limits_take_effect_at_launch_and_keep_session_overrides() {
    let home = tempfile::tempdir().unwrap();
    let mut control = ProviderControl::new();
    let mut harness = Harness::open(home.path(), &root_id(), control.provider.clone(), 1).await;
    harness.config.write().await.subagents_mut().max_total_secs = std::num::NonZeroU32::new(10800);

    let first = harness.child("first", "start a long task").await;
    harness.launch(&first).await.unwrap();
    let first_call = control.next().await;
    let first_policy = harness.ctx.agent_runners.read().await[&first.id]
        .child_watchdog_policy
        .unwrap();
    assert_eq!(first_policy.max_total_secs, 10800);
    assert_eq!(first_policy.max_idle_secs, 900);
    assert!(!first_policy.total_timeout_reached(10800, 0, true));

    {
        let mut config = harness.config.write().await;
        config.subagents_mut().max_total_secs = std::num::NonZeroU32::new(7200);
        config.subagents_mut().max_idle_secs = std::num::NonZeroU32::new(1200);
    }
    let running_policy = harness.ctx.agent_runners.read().await[&first.id]
        .child_watchdog_policy
        .unwrap();
    assert_eq!(running_policy.max_total_secs, 10800);
    assert_eq!(running_policy.max_idle_secs, 900);
    first_call.complete("first finished");
    assert_eq!(harness.completion().await.1, "completed");

    let mut next = harness.child("next", "start the next task").await;
    next.metadata
        .insert("child_watchdog.max_idle_secs".into(), "1800".into());
    harness.store.save_session(&next).await.unwrap();
    harness.launch(&next).await.unwrap();
    let next_call = control.next().await;
    let next_policy = harness.ctx.agent_runners.read().await[&next.id]
        .child_watchdog_policy
        .unwrap();
    assert_eq!(next_policy.max_total_secs, 7200);
    assert_eq!(next_policy.max_idle_secs, 1800);
    next_call.complete("second finished");
    assert_eq!(harness.completion().await.1, "completed");
    harness.runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn configured_short_limits_timeout_local_children_without_interval_overrides() {
    for (idle, expected) in [(false, "max_total_secs=1"), (true, "max_idle_secs=1")] {
        let home = tempfile::tempdir().unwrap();
        let control = ProviderControl::new();
        let mut harness = Harness::open(home.path(), &root_id(), control.provider.clone(), 1).await;
        let limit = std::num::NonZeroU32::new(1);
        {
            let mut config = harness.config.write().await;
            if idle {
                config.subagents_mut().max_idle_secs = limit;
            } else {
                config.subagents_mut().max_total_secs = limit;
            }
        }
        let child = harness
            .child("held-provider", "Wait for the model response")
            .await;
        harness.launch(&child).await.unwrap();
        let (id, status, error) =
            tokio::time::timeout(Duration::from_secs(10), harness.completion())
                .await
                .expect("a one-second limit must expire before the default 15-second interval");
        assert_eq!(id, child.id);
        assert_eq!(status, "timeout");
        assert!(
            error
                .as_deref()
                .is_some_and(|error| error.contains(expected)),
            "{error:?}"
        );
        harness.assert_terminal(&child, "timeout").await;
        harness.runner.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn total_watchdog_cancels_in_flight_turn_without_a_provider_failure() {
    let home = tempfile::tempdir().unwrap();
    let mut control = ProviderControl::new();
    let mut harness = Harness::open(home.path(), &root_id(), control.provider.clone(), 1).await;
    let mut child = harness
        .child("timeout", "Wait for the model response")
        .await;
    child
        .metadata
        .insert("child_watchdog.max_total_secs".into(), "3600".into());
    child
        .metadata
        .insert("child_watchdog.check_interval_secs".into(), "1".into());
    harness.store.save_session(&child).await.unwrap();

    let (log, capture) = capture_child_log();
    harness.launch(&child).await.unwrap();
    let in_flight = control.next().await;
    // Age the watchdog observation only after the provider is in flight.
    harness
        .ctx
        .agent_runners
        .write()
        .await
        .get_mut(&child.id)
        .unwrap()
        .started_at = chrono::Utc::now() - chrono::Duration::seconds(3601);
    let (id, status, error) = harness.completion().await;
    assert_eq!(id, child.id);
    assert_eq!(status, "timeout");
    assert!(error.unwrap().contains("max_total_secs=3600"));
    assert!(in_flight.reply.is_closed());
    harness.assert_terminal(&child, "timeout").await;
    drop(capture);

    let output = std::fs::read_to_string(log.path()).unwrap();
    assert!(
        output.lines().any(|line| line.contains("WARN")
            && line.contains(&child.id)
            && line.contains("max_total_secs=3600")),
        "{output}"
    );
    assert!(
        output.lines().any(|line| line.contains("INFO")
            && line.contains(&child.id)
            && line.contains("Turn cancelled during LLM call")),
        "{output}"
    );
    assert!(!output.contains("LLM call failed terminally"), "{output}");
    harness.runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn production_local_task_provider_error_confirms_stop_and_releases_slot() {
    let home = tempfile::tempdir().unwrap();
    let mut control = ProviderControl::new();
    let mut harness = Harness::open(home.path(), &root_id(), control.provider.clone(), 1).await;
    let child = harness.child("error", "ordinary provider failure").await;
    let (log, capture) = capture_child_log();
    harness.launch(&child).await.unwrap();
    assert!(control
        .next()
        .await
        .reply
        .send(ProviderReply::Error)
        .is_ok());
    let (id, status, error) = harness.completion().await;
    assert_eq!(id, child.id);
    assert_eq!(status, "error");
    assert!(
        error
            .as_deref()
            .is_some_and(|error| error.contains("controlled permanent provider failure")),
        "{error:?}"
    );
    harness.assert_terminal(&child, "error").await;
    drop(capture);
    let output = std::fs::read_to_string(log.path()).unwrap();
    assert!(
        output.lines().any(|line| line.contains("ERROR")
            && line.contains(&child.id)
            && line.contains("LLM call failed terminally")
            && line.contains("controlled permanent provider failure")),
        "{output}"
    );
    assert_eq!(control.provider.active.load(Ordering::SeqCst), 0);
    assert_eq!(harness.runner.concurrency.available_permits(), 1);
    let healthy = harness
        .child("after-error", "healthy task after provider error")
        .await;
    harness.launch(&healthy).await.unwrap();
    control.next().await.complete("ordinary error recovered");
    assert_eq!(harness.completion().await.1, "completed");
    harness.assert_terminal(&healthy, "completed").await;
    harness.runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn production_local_restart_replays_canonical_inbox_once_after_confirmed_stop() {
    let home = tempfile::tempdir().unwrap();
    let parent_id = root_id();
    let mut control = ProviderControl::new();
    let mut harness = Harness::open(home.path(), &parent_id, control.provider.clone(), 1).await;
    let child = harness.child("replay", "initial task before restart").await;
    harness.launch(&child).await.unwrap();
    control.next().await.complete("first result");
    assert_eq!(harness.completion().await.1, "completed");
    let first = harness.assert_terminal(&child, "completed").await;
    let first_source =
        crate::execution::ChildCompletionSource::from_committed_session(&first).unwrap();
    let first_actor = harness.store.inspect_actor(&child.id).await.unwrap();
    let envelope =
        SessionMessageEnvelope::user_input(&child.id, "durable continuation across restart");
    let admission = harness.messenger.admit(envelope.clone()).await.unwrap();
    harness
        .messenger
        .prepare_activation(&admission)
        .await
        .unwrap();
    assert_eq!(harness.inbox.inspect(&child.id).await.unwrap().pending, 1);
    harness.runner.shutdown().await.unwrap();
    drop(harness);

    let mut reopened = Harness::open(home.path(), &parent_id, control.provider.clone(), 1).await;
    reopened
        .router
        .reconcile_wake(&child.id, chrono::Utc::now())
        .await
        .unwrap();
    let successor = control.next().await;
    assert_eq!(
        successor
            .messages
            .iter()
            .filter(|message| message.id == envelope.id.as_str())
            .count(),
        1
    );
    assert!(successor.sees("first result"));
    successor.complete("resumed once");
    let (id, status, error) = reopened.completion().await;
    assert_eq!(id, child.id);
    assert_eq!(status, "completed", "{error:?}");
    let saved = reopened.assert_terminal(&child, "completed").await;
    assert_eq!(
        saved
            .messages
            .iter()
            .filter(|message| message.id == envelope.id.as_str())
            .count(),
        1
    );
    let source = crate::execution::ChildCompletionSource::from_committed_session(&saved).unwrap();
    assert_ne!(source.activation_run_id, first_source.activation_run_id);
    let actor = reopened.store.inspect_actor(&child.id).await.unwrap();
    assert_eq!(
        actor.actor.current_attempt,
        first_actor.actor.current_attempt + 1
    );
    let backlog = reopened.inbox.inspect(&child.id).await.unwrap();
    assert_eq!(backlog.pending + backlog.claimed, 0);
    assert!(reopened
        .inbox
        .was_admitted(&child.id, &envelope.id)
        .await
        .unwrap());
    reopened
        .router
        .reconcile_wake(&child.id, chrono::Utc::now())
        .await
        .unwrap();
    assert!(matches!(
        control.calls.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    reopened.runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn production_local_restart_rejects_unknown_stop_without_relaunch_or_false_terminal() {
    let home = tempfile::tempdir().unwrap();
    let parent_id = root_id();
    let mut control = ProviderControl::new();
    let original = Harness::open(home.path(), &parent_id, control.provider.clone(), 1).await;
    let mut child = original
        .child("unknown", "must not replay an unproven task")
        .await;
    let child_birth = child.created_at;
    record_local_task_observation(
        &mut child,
        "unproven-before-restart",
        child_birth,
        "running",
    );
    child.set_last_run_status("running");
    original.store.save_session(&child).await.unwrap();
    original.store.ensure_actor(&child.id).await.unwrap();
    let old_now = chrono::Utc::now() - chrono::Duration::minutes(1);
    let expired = original
        .store
        .claim_activation(&ActorActivationClaim {
            actor_id: child.id.clone(),
            run_id: "unproven-before-restart".into(),
            lease_owner: "lost-local-host".into(),
            lease_expires_at: old_now + chrono::Duration::seconds(10),
            inbox_generation: 0,
            placement_ref: None,
            now: old_now,
        })
        .await
        .unwrap();
    original
        .store
        .start_activation(&expired.fence(), old_now)
        .await
        .unwrap();
    let unproven_actor = original.store.inspect_actor(&child.id).await.unwrap();
    assert!(unproven_actor.activation.as_ref().unwrap().lease_expires_at < chrono::Utc::now());
    original.runner.shutdown().await.unwrap();
    drop(original);

    let reopened = Harness::open(home.path(), &parent_id, control.provider.clone(), 1).await;
    let error = reopened.launch(&child).await.unwrap_err();
    assert!(
        error.contains("confirmed stop") && error.contains("blocked"),
        "{error}"
    );
    assert!(matches!(
        control.calls.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    let saved = reopened
        .store
        .load_session(&child.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.last_run_status().as_deref(), Some("running"));
    assert_eq!(
        serde_json::to_value(&saved.messages).unwrap(),
        serde_json::to_value(&child.messages).unwrap()
    );
    assert!(!saved.metadata.contains_key("runtime.local_task.instance"));
    assert!(crate::execution::ChildCompletionSource::from_committed_session(&saved).is_none());
    assert!(lock(&reopened.runner.executions).is_empty());
    assert_eq!(
        reopened.store.inspect_actor(&child.id).await.unwrap(),
        unproven_actor,
        "lease expiry alone must neither authorize replacement nor fabricate a stop"
    );
    reopened.assert_no_worker_artifacts();
    reopened.runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn production_local_task_queued_cancellation_does_not_enter_provider_or_block_sibling() {
    let home = tempfile::tempdir().unwrap();
    let physical_home = home.path().canonicalize().unwrap();
    let mut control = ProviderControl::new();
    let mut harness = Harness::open(&physical_home, &root_id(), control.provider.clone(), 1).await;
    let active = harness
        .child("active", "active child holds only slot")
        .await;
    let queued = harness
        .child("queued", "cancel while waiting for slot")
        .await;
    harness.launch(&active).await.unwrap();
    let active_call = control.next().await;
    harness.launch(&queued).await.unwrap();
    assert_eq!(harness.runner.concurrency.available_permits(), 0);
    let (active_run, queued_run, queued_cancel) = {
        let runners = harness.ctx.agent_runners.read().await;
        (
            runners[&active.id].run_id.clone(),
            runners[&queued.id].run_id.clone(),
            runners[&queued.id].cancel_token.clone(),
        )
    };
    let active_startup = harness
        .runner
        .native_task_startup(&active.id, &active_run, active.created_at)
        .unwrap();
    assert_eq!(*active_startup.borrow(), NativeTaskStartup::Started);
    let queued_startup = harness
        .runner
        .native_task_startup(&queued.id, &queued_run, queued.created_at)
        .unwrap();
    assert_eq!(
        *queued_startup.borrow(),
        NativeTaskStartup::WaitingForCapacity
    );
    let snapshot = harness
        .store
        .actor_subtree_snapshot_v2(
            ActorSnapshotPrincipal::host_owner(),
            &harness.parent.id,
            &harness.parent.id,
            ActorSnapshotLimits::default(),
        )
        .await
        .unwrap();
    let active_node = snapshot
        .nodes
        .iter()
        .find(|node| node.actor.actor_id == active.id)
        .unwrap();
    assert_eq!(
        active_node.local_task.as_ref().unwrap().state,
        PublicLocalTaskState::Running
    );
    assert_eq!(
        active_node.actor.placement_class,
        Some(bamboo_domain::ActorPlacementClass::Local)
    );
    let queued_node = snapshot
        .nodes
        .iter()
        .find(|node| node.actor.actor_id == queued.id)
        .unwrap();
    assert!(queued_node.actor.placement_class.is_none());

    let foreign_store = bamboo_storage::SessionStoreV2::new(physical_home)
        .await
        .unwrap();
    let foreign_view = foreign_store
        .actor_subtree_snapshot_v2(
            ActorSnapshotPrincipal::host_owner(),
            &harness.parent.id,
            &active.id,
            ActorSnapshotLimits::default(),
        )
        .await
        .unwrap();
    assert!(foreign_view.nodes[0].actor.placement_class.is_none());
    assert!(harness
        .runner
        .native_task_startup(&queued.id, &active_run, queued.created_at)
        .is_none());
    assert!(harness
        .runner
        .native_task_startup(
            &queued.id,
            &queued_run,
            queued.created_at + chrono::Duration::seconds(1),
        )
        .is_none());
    queued_cancel.cancel();
    let (id, status, error) = harness.completion().await;
    assert_eq!(
        id, queued.id,
        "queued cancellation must not wait for sibling slot"
    );
    assert_eq!(status, "cancelled", "{error:?}");
    harness.assert_terminal(&queued, "cancelled").await;
    assert!(harness
        .runner
        .native_task_startup(&queued.id, &queued_run, queued.created_at)
        .is_none());
    assert!(matches!(
        control.calls.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert_eq!(control.provider.active.load(Ordering::SeqCst), 1);
    active_call.complete("active sibling finishes independently");
    let (id, status, error) = harness.completion().await;
    assert_eq!(id, active.id);
    assert_eq!(status, "completed", "{error:?}");
    harness.assert_terminal(&active, "completed").await;
    harness.runner.shutdown().await.unwrap();
}

async fn arm_parent_wait(harness: &mut Harness, child: &Session) {
    use bamboo_domain::{
        AgentRuntimeState, AgentStatusState, ChildWaitPolicy, SuspensionState,
        WaitingForChildrenState,
    };

    let mut parent = harness.parent.clone();
    let now = chrono::Utc::now();
    let mut runtime = AgentRuntimeState::new("root-awaiting-native-child");
    runtime.status = AgentStatusState::Suspended;
    runtime.suspension = Some(SuspensionState {
        reason: "waiting_for_children".into(),
        suspended_at: now,
        resumable: true,
        hook_point: None,
    });
    let mut wait =
        WaitingForChildrenState::for_children(vec![child.id.clone()], ChildWaitPolicy::All, now);
    wait.registered_by_tool_call_id = Some("native-child-launch".into());
    runtime.waiting_for_children = Some(wait);
    parent.agent_runtime_state = Some(runtime);
    parent.metadata.insert(
        "runtime.suspend_reason".into(),
        "waiting_for_children".into(),
    );
    parent.set_last_run_status("suspended");
    harness.store.save_session(&parent).await.unwrap();
    harness.ctx.completion_handler = Some(harness.coordinator.clone());
}

async fn assert_parent_resumed(harness: &Harness) {
    let parent = &harness.parent;
    tokio::time::timeout(WAIT, async {
        loop {
            let terminal = harness
                .ctx
                .agent_runners
                .read()
                .await
                .get(&parent.id)
                .is_some_and(|runner| {
                    !matches!(runner.status, crate::execution::AgentStatus::Running)
                });
            if terminal && harness.router.current_run_id(&parent.id).await.is_none() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("real Root successor must durably finish");
    let saved = harness
        .store
        .load_session(&parent.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.last_run_status().as_deref(), Some("completed"));
    assert!(saved
        .agent_runtime_state
        .as_ref()
        .and_then(|state| state.waiting_for_children.as_ref())
        .is_none());
    assert!(!saved.metadata.contains_key("runtime.suspend_reason"));
    assert_eq!(
        saved
            .messages
            .iter()
            .filter(|message| message.content == "parent resumed from the native child")
            .count(),
        1
    );
    let backlog = harness.inbox.inspect(&parent.id).await.unwrap();
    assert_eq!(backlog.pending + backlog.claimed, 0);
    assert!(saved
        .session_inbox_admission()
        .is_some_and(|admission| admission.last_admitted_sequence > 0));
}

#[tokio::test]
async fn production_local_child_completion_resumes_waiting_parent_through_canonical_inbox() {
    verify_parent_completion(false).await;
}

#[tokio::test]
async fn production_local_restart_recovers_a_lost_callback_after_child_publication_once() {
    verify_parent_completion(true).await;
}

async fn verify_parent_completion(restart: bool) {
    let home = tempfile::tempdir().unwrap();
    let mut control = ProviderControl::new();
    let mut harness = Harness::open(home.path(), &root_id(), control.provider.clone(), 1).await;
    let child = harness
        .child("parent-wait", "private native child assignment")
        .await;
    arm_parent_wait(&mut harness, &child).await;

    if restart {
        // Simulate losing the process after publication but before parent notification.
        harness.ctx.completion_handler = None;
    }
    // The actual local Child, rather than a fabricated completion event,
    // produces the result consumed by the real coordinator and Root Agent.
    harness.launch(&child).await.unwrap();
    let child_call = control.next().await;
    assert!(child_call.sees("private native child assignment"));
    child_call.complete("native child result for the parent");
    let (id, status, error) = harness.completion().await;
    assert_eq!(id, child.id);
    assert_eq!(status, "completed", "{error:?}");

    if restart {
        let parent_id = harness.parent.id.clone();
        let saved = harness.assert_terminal(&child, "completed").await;
        assert_eq!(harness.inbox.inspect(&parent_id).await.unwrap().pending, 0);
        harness.runner.shutdown().await.unwrap();
        drop(harness);
        harness = Harness::open(home.path(), &parent_id, control.provider.clone(), 1).await;
        let wait = harness
            .parent
            .agent_runtime_state
            .as_ref()
            .unwrap()
            .waiting_for_children
            .clone()
            .unwrap();
        for _ in 0..2 {
            harness
                .coordinator
                .sweep_child_wait_at_for_test(
                    &parent_id,
                    wait.clone(),
                    wait.registered_at + chrono::Duration::minutes(2),
                )
                .await;
        }
        let after = harness.assert_terminal(&child, "completed").await;
        assert_eq!(
            crate::execution::ChildCompletionSource::from_committed_session(&after),
            crate::execution::ChildCompletionSource::from_committed_session(&saved)
        );
    }
    let parent_call = control.next().await;
    assert_eq!(parent_call.process_id, std::process::id());
    assert!(!parent_call.sees("private native child assignment"));
    assert_eq!(
        parent_call
            .messages
            .iter()
            .filter(|message| {
                message
                    .content
                    .contains("Child final response:\nnative child result for the parent")
                    && message
                        .metadata
                        .as_ref()
                        .and_then(|metadata| metadata.get("runtime_kind"))
                        .and_then(serde_json::Value::as_str)
                        == Some("child_completion_resume")
            })
            .count(),
        1,
        "Root must reason over exactly one canonical Child result"
    );
    parent_call.complete("parent resumed from the native child");

    assert_parent_resumed(&harness).await;
    harness.assert_terminal(&child, "completed").await;
    assert!(matches!(
        control.calls.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    harness.runner.shutdown().await.unwrap();
}

/// These lifecycle tests use a genuinely accepted Actor setup and the real
/// no-work cancellation/drain path. They do not manufacture a task-stop proof:
/// no Agent is launched, and stop_unstarted permanently closes that launch.
async fn checkpoint_unstarted_cancellation(
    runner: &LocalTaskChildRunner,
    execution: &Execution,
    mut child: Session,
    run_id: &str,
) -> Session {
    execution.cancel.cancel();
    runner
        .stop_unstarted(execution, &mut child, run_id)
        .await
        .unwrap();
    child.set_last_run_status("cancelled");
    child.set_last_run_error("cancelled before Agent launch in lifecycle regression");
    execution
        .persistence
        .checkpoint_runtime_session(&mut child)
        .await
        .unwrap();
    child
}

#[tokio::test]
async fn local_admission_stays_occupied_through_publication_tail_then_releases_without_harvest() {
    let home = tempfile::tempdir().unwrap();
    let mut control = ProviderControl::new();
    let mut config = Config::default();
    config.subagents_mut().max_concurrent = Some(1);
    config.subagents_mut().max_admitted_per_root = std::num::NonZeroU32::new(1);
    config.subagents_mut().root_admission_wait_ms = Some(5);
    let mut harness = Harness::open_configured(
        home.path(),
        &root_id(),
        control.provider.clone(),
        config,
        Arc::new(EmptyTools),
        Arc::new(EmptyCeiling),
        false,
    )
    .await;
    let child = harness
        .child("publication-tail", "unused unstarted Child input")
        .await;
    let run_id = "actual-publication-tail-coordinator";
    let registration = harness
        .router
        .register_run(&child.id, run_id)
        .await
        .unwrap();
    let before = harness.runner.admission.available_permits();
    harness
        .runner
        .prepare_child_execution(&child, run_id, CancellationToken::new())
        .await
        .unwrap();
    let execution = harness.runner.execution(&child, run_id).unwrap();
    assert_eq!(harness.runner.admission.available_permits(), before - 1);

    let (release_finish, finish_released) = oneshot::channel();
    let (finished, finish_observed) = oneshot::channel();
    let (release_tail, tail_released) = oneshot::channel();
    let coordinator = {
        let runner = harness.runner.clone();
        let execution = execution.clone();
        let child = child.clone();
        tokio::spawn(async move {
            finish_released.await.unwrap();
            let stopped =
                checkpoint_unstarted_cancellation(&runner, &execution, child, run_id).await;
            runner
                .finish_child_execution(&stopped, run_id, true)
                .await
                .unwrap();
            finished.send(()).unwrap();
            // This real task remains alive after backend finalization, just as
            // SDK publication may still be writing Root completion delivery.
            tail_released.await.unwrap();
        })
    };
    assert!(harness
        .runner
        .track_child_task(&child.id, run_id, coordinator)
        .is_none());
    assert_eq!(
        harness.runner.admission.available_permits(),
        before - 1,
        "tracking must transfer admission to the actual coordinator, not release it"
    );
    release_finish.send(()).unwrap();
    tokio::time::timeout(WAIT, finish_observed)
        .await
        .unwrap()
        .unwrap();
    assert!(lock(&harness.runner.executions).get(&child.id).is_none());
    assert_eq!(
        harness
            .store
            .inspect_actor(&child.id)
            .await
            .unwrap()
            .activation
            .unwrap()
            .status,
        ActorActivationStatus::Cancelled
    );
    assert_eq!(
        harness.runner.admission.available_permits(),
        before - 1,
        "finish must not release capacity while the publication tail is alive"
    );
    let mut refused = harness
        .child("pending-tail", "must not run during publication")
        .await;
    arm_parent_wait(&mut harness, &refused).await;
    let (notices, mut received_notice) = mpsc::unbounded_channel();
    let mut ctx = harness.ctx.clone();
    ctx.child_run_launch_hook = Some(Arc::new(StartupNotice(notices)));
    let scheduler = crate::execution::SpawnScheduler::new(ctx);
    let generation = announce_launch(&harness, &scheduler, &mut refused).await;
    assert_eq!(
        tokio::time::timeout(WAIT, received_notice.recv())
            .await
            .unwrap(),
        Some((
            refused.id.clone(),
            crate::execution::spawn::ROOT_CHILD_ADMISSION_LIMIT_MESSAGE,
        ))
    );
    let reason = crate::execution::spawn::ROOT_CHILD_ADMISSION_LIMIT_MESSAGE;
    let (id, status, error) = harness.completion().await;
    assert_eq!(id, refused.id);
    assert_eq!(status, "error");
    assert_eq!(error.as_deref(), Some(reason));
    assert!(harness.router.current_run_id(&id).await.is_none());
    let closed = harness.store.load_session(&id).await.unwrap().unwrap();
    assert_eq!(closed.last_run_status().as_deref(), Some("error"));
    assert!(harness
        .store
        .list_child_run_statuses(&harness.parent.id)
        .await
        .unwrap()
        .iter()
        .any(|(child_id, status)| child_id == &id && status.as_deref() == Some("error")));
    assert_eq!(
        closed.messages.last().unwrap().content,
        "must not run during publication"
    );
    assert!(closed.is_child_launch_cancelled(generation));
    assert!(closed.recoverable_child_launch_generation().is_none());
    assert!(closed.host_run_id().is_none());
    assert!(harness
        .store
        .inspect_actor(&id)
        .await
        .unwrap()
        .activation
        .is_none());
    let resumed = control.next().await;
    assert!(resumed
        .messages
        .iter()
        .any(|message| message.content.contains(reason)));
    assert!(!resumed.sees("must not run during publication"));
    resumed.complete("parent resumed from the native child");
    assert_parent_resumed(&harness).await;
    release_tail.send(()).unwrap();
    tokio::time::timeout(WAIT, async {
        while harness.runner.admission.available_permits() != before {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("coordinator join must return capacity without another prepare/track harvest");
    assert!(
        !lock(&harness.runner.coordinators).is_empty(),
        "the no-harvest assertion must observe a retained supervisor handle"
    );
    assert!(matches!(
        control.calls.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    // Closing the timed-out generation must not poison a deliberate retry.
    let mut retry = closed;
    assert!(announce_launch(&harness, &scheduler, &mut retry).await > generation);
    control
        .next()
        .await
        .complete("retried after capacity returned");
    let (id, status, error) = harness.completion().await;
    assert_eq!(id, retry.id);
    assert_eq!(status, "completed", "{error:?}");
    registration.finish(0).await.unwrap();
    harness.runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn local_shutdown_keeps_harvested_panic_and_wakes_both_finish_and_shutdown_handoff_waiters() {
    let home = tempfile::tempdir().unwrap();
    let control = ProviderControl::new();
    let harness = Harness::open(home.path(), &root_id(), control.provider.clone(), 1).await;
    let child = harness
        .child("shutdown-handoff", "unused accepted setup input")
        .await;
    let run_id = "actual-shutdown-handoff-coordinator";
    let registration = harness
        .router
        .register_run(&child.id, run_id)
        .await
        .unwrap();
    let cancel = CancellationToken::new();
    harness
        .runner
        .prepare_child_execution(&child, run_id, cancel.clone())
        .await
        .unwrap();
    let execution = harness.runner.execution(&child, run_id).unwrap();

    // A real already-finished task failure must survive being harvested by a
    // later accepted handoff while shutdown is waiting for that handoff.
    let failed = tokio::spawn(async {
        panic!("actual coordinator panic retained during shutdown handoff");
        #[allow(unreachable_code)]
        Ok::<(), String>(())
    });
    tokio::time::timeout(WAIT, async {
        while !failed.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("injected real coordinator task must finish panicking");
    lock(&harness.runner.coordinators).push(failed);
    let shutdown = {
        let runner = harness.runner.clone();
        tokio::spawn(async move { runner.shutdown().await })
    };
    tokio::time::timeout(WAIT, cancel.cancelled())
        .await
        .unwrap();
    // Cancellation is sent after shutdown snapshots accepted execution. Wait
    // for its persistent watch subscription before creating the other waiter.
    tokio::time::timeout(WAIT, async {
        while execution.launch_handoff.receiver_count() < 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("shutdown must park on the accepted setup handoff");
    assert!(!shutdown.is_finished());

    let (enter_finish, finish_entered) = oneshot::channel();
    let coordinator = {
        let runner = harness.runner.clone();
        let execution = execution.clone();
        let child = child.clone();
        tokio::spawn(async move {
            let stopped =
                checkpoint_unstarted_cancellation(&runner, &execution, child, run_id).await;
            enter_finish.send(()).unwrap();
            runner
                .finish_child_execution(&stopped, run_id, true)
                .await
                .unwrap();
        })
    };
    tokio::time::timeout(WAIT, finish_entered)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(WAIT, async {
        while execution.launch_handoff.receiver_count() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("finish and shutdown must both be waiting before the single handoff");
    assert!(harness
        .runner
        .track_child_task(&child.id, run_id, coordinator)
        .is_none());
    let result = tokio::time::timeout(WAIT, shutdown)
        .await
        .expect("one published handoff must wake both finish and shutdown")
        .expect("shutdown task itself must join");
    let error =
        result.expect_err("harvest during shutdown must not turn a coordinator panic into success");
    assert!(error.contains("panic"), "{error}");
    assert!(
        lock(&execution.stop).is_some(),
        "no-work cancellation really drained its resource domain"
    );
    assert!(lock(&harness.runner.executions).get(&child.id).is_none());
    assert_eq!(
        harness
            .store
            .inspect_actor(&child.id)
            .await
            .unwrap()
            .activation
            .unwrap()
            .status,
        ActorActivationStatus::Cancelled
    );
    registration.finish(0).await.unwrap();
}

#[tokio::test]
async fn local_unstarted_cleanup_failure_records_durable_unknown_stop() {
    let home = tempfile::tempdir().unwrap();
    let control = ProviderControl::new();
    let harness = Harness::open(home.path(), &root_id(), control.provider.clone(), 1).await;
    let child = harness
        .child("unstarted-unknown", "never enters Agent")
        .await;
    let run_id = "accepted-unstarted-cleanup-failure";
    let registration = harness
        .router
        .register_run(&child.id, run_id)
        .await
        .unwrap();
    harness
        .runner
        .prepare_child_execution(&child, run_id, CancellationToken::new())
        .await
        .unwrap();
    let execution = harness.runner.execution(&child, run_id).unwrap();
    let (log, capture) = capture_child_log();
    execution
        .resources
        .record_unconfirmed("owned setup resource stop cannot be confirmed");
    assert!(harness
        .runner
        .abandon_child_execution(&child, run_id)
        .await
        .is_err());
    assert!(execution.resources.close_and_drain().await.is_err());
    drop(capture);
    let warnings = std::fs::read_to_string(log.path()).unwrap();
    let mut reports = warnings
        .lines()
        .filter(|line| line.contains("local task resource drain failed"));
    let report = reports.next().expect("drain failure must be visible");
    assert!(report.contains("WARN") && report.contains(&child.id) && report.contains(run_id));
    assert!(report.contains("owned setup resource stop cannot be confirmed"));
    assert!(
        reports.next().is_none(),
        "re-reading a failed drain must not log twice"
    );
    let cold = bamboo_storage::SessionStoreV2::new(home.path().to_path_buf())
        .await
        .unwrap();
    let saved = cold.load_session(&child.id).await.unwrap().unwrap();
    assert_eq!(
        saved.metadata["runtime.local_task.state"],
        "stop_unconfirmed"
    );
    assert_eq!(saved.metadata["runtime.local_task.run_id"], run_id);
    assert_eq!(
        saved.metadata["runtime.local_task.child_birth"],
        child.created_at.to_rfc3339()
    );
    assert_eq!(
        saved.metadata["runtime.local_task.reason"],
        "execution_stop_unconfirmed"
    );
    assert!(!saved.metadata.contains_key("runtime.local_task.instance"));
    assert!(lock(&execution.stop).is_none());
    assert!(execution.task.lock().await.is_none());
    registration.quarantine().await;
    assert!(harness
        .runner
        .shutdown()
        .await
        .unwrap_err()
        .contains("unconfirmed"));
}

#[tokio::test]
async fn local_unstarted_safe_abandon_persists_typed_failure_and_cache_after_reopen() {
    use bamboo_domain::AgentStatusState;
    let home = tempfile::tempdir().unwrap();
    let mut control = ProviderControl::new();
    let harness = Harness::open(home.path(), &root_id(), control.provider.clone(), 1).await;
    let child = harness
        .child("unstarted-terminal", "retain unexecuted input")
        .await;
    let run = "accepted-unstarted-terminal";
    let registration = harness.router.register_run(&child.id, run).await.unwrap();
    harness
        .runner
        .prepare_child_execution(&child, run, CancellationToken::new())
        .await
        .unwrap();
    harness.store.begin_host_run(&child, run).await.unwrap();
    let child = harness
        .store
        .load_session(&child.id)
        .await
        .unwrap()
        .unwrap();
    harness
        .runner
        .abandon_child_execution(&child, run)
        .await
        .unwrap();
    let cold = bamboo_storage::SessionStoreV2::new(home.path().into())
        .await
        .unwrap();
    let saved = cold.load_session(&child.id).await.unwrap().unwrap();
    assert_eq!(saved.last_run_status().as_deref(), Some("error"));
    assert_eq!(
        saved.agent_runtime_state.as_ref().unwrap().status,
        AgentStatusState::Failed
    );
    assert_eq!(
        harness
            .ctx
            .sessions_cache
            .get(&child.id)
            .unwrap()
            .read()
            .agent_runtime_state
            .as_ref()
            .unwrap()
            .status,
        AgentStatusState::Failed
    );
    assert!(matches!(
        control.calls.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    assert_eq!(
        harness
            .store
            .inspect_actor(&child.id)
            .await
            .unwrap()
            .activation
            .unwrap()
            .status,
        ActorActivationStatus::Failed
    );
    registration.finish(0).await.unwrap();
    harness.runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn local_coordinator_abort_joins_agent_and_late_writer_before_unknown_observation() {
    let home = tempfile::tempdir().unwrap();
    let mut control = ProviderControl::new();
    let harness = Harness::open(home.path(), &root_id(), control.provider.clone(), 1).await;
    let mut child = harness
        .child("coordinator-abort", "enter the real Agent provider")
        .await;
    let run_id = "actual-coordinator-aborted-during-agent";
    let registration = harness
        .router
        .register_run(&child.id, run_id)
        .await
        .unwrap();
    let cancel = CancellationToken::new();
    harness
        .runner
        .prepare_child_execution(&child, run_id, cancel.clone())
        .await
        .unwrap();
    let execution = harness.runner.execution(&child, run_id).unwrap();
    child
        .agent_runtime_state
        .get_or_insert_with(Default::default)
        .run_id = run_id.into();
    execution
        .persistence
        .checkpoint_runtime_session(&mut child)
        .await
        .unwrap();
    let admission_during = harness.runner.admission.available_permits();
    let (events, mut event_rx) = mpsc::channel(256);
    let event_drain = tokio::spawn(async move { while event_rx.recv().await.is_some() {} });
    let coordinator = {
        let runner = harness.runner.clone();
        let mut child = child.clone();
        let job = SpawnJob {
            parent_session_id: harness.parent.id.clone(),
            child_session_id: child.id.clone(),
            model: MODEL.into(),
            disabled_tools: None,
        };
        tokio::spawn(async move {
            let _ = runner
                .execute_external_child(&mut child, &job, events, cancel)
                .await;
        })
    };
    let abort = coordinator.abort_handle();
    harness
        .runner
        .track_child_task(&child.id, run_id, coordinator);
    let _actual_provider_call = control.next().await;
    let mut stale = execution
        .persistence
        .load_runtime_control_plane(&child.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stale.metadata["runtime.local_task.state"], "running");
    let (release_write, write_released) = oneshot::channel();
    let persistence = execution.persistence.clone();
    let late_write = execution
        .resources
        .spawn_owned(async move {
            write_released.await.unwrap();
            // A real registered resource still owns the old Running control plane.
            // It must finish writing before the supervisor's final observation.
            persistence
                .save_runtime_control_plane(&mut stale)
                .await
                .unwrap();
        })
        .unwrap();
    abort.abort();
    tokio::time::timeout(WAIT, execution.cancel.cancelled())
        .await
        .unwrap();
    // The coordinator is already joined before it cancels this token. The
    // supervisor must now own the actual Agent join mutex while the gated
    // resource keeps that Agent unfinished. An implementation that only
    // signals cancellation never acquires this ownership and fails here.
    tokio::time::timeout(WAIT, async {
        loop {
            if execution.task.try_lock().is_err() {
                break;
            }
            assert!(
                lock(&harness.runner.coordinators)
                    .iter()
                    .any(|task| !task.is_finished()),
                "supervisor exited without joining the surviving Agent writer"
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("supervisor must take ownership of the Agent join before recording unknown");
    let before_release = execution
        .persistence
        .load_runtime_control_plane(&child.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        before_release.metadata["runtime.local_task.state"], "running",
        "unknown cannot be finalized while the old writer remains active"
    );
    assert!(
        lock(&harness.runner.coordinators)
            .iter()
            .any(|task| !task.is_finished()),
        "cancel is not evidence that the separate Agent/resource writer has exited"
    );
    assert_eq!(
        harness.runner.admission.available_permits(),
        admission_during
    );
    assert!(lock(&execution.stop).is_none());
    release_write.send(()).unwrap();
    tokio::time::timeout(WAIT, late_write)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(WAIT, async {
        while !lock(&harness.runner.coordinators)
            .iter()
            .all(|task| task.is_finished())
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tokio::time::timeout(WAIT, event_drain)
        .await
        .unwrap()
        .unwrap();
    let cold = bamboo_storage::SessionStoreV2::new(home.path().to_path_buf())
        .await
        .unwrap();
    let saved = cold.load_session(&child.id).await.unwrap().unwrap();
    assert_eq!(
        saved.metadata["runtime.local_task.state"],
        "stop_unconfirmed"
    );
    assert_eq!(saved.metadata["runtime.local_task.run_id"], run_id);
    assert!(!saved.metadata.contains_key("runtime.local_task.instance"));
    assert!(crate::execution::ChildCompletionSource::from_committed_session(&saved).is_none());
    assert!(execution.task.lock().await.is_none());
    assert!(lock(&execution.stop).is_none());
    assert_eq!(
        harness.runner.admission.available_permits(),
        admission_during
    );
    registration.quarantine().await;
    assert!(harness.runner.shutdown().await.is_err());
}

#[tokio::test]
async fn local_confirmed_stop_without_publication_keeps_admission_after_coordinator_exit() {
    let home = tempfile::tempdir().unwrap();
    let control = ProviderControl::new();
    let harness = Harness::open(home.path(), &root_id(), control.provider.clone(), 1).await;
    let child = harness
        .child("unpublished-stop", "unused accepted setup input")
        .await;
    let run_id = "stopped-unpublished-coordinator";
    let registration = harness
        .router
        .register_run(&child.id, run_id)
        .await
        .unwrap();
    let before = harness.runner.admission.available_permits();
    harness
        .runner
        .prepare_child_execution(&child, run_id, CancellationToken::new())
        .await
        .unwrap();
    let execution = harness.runner.execution(&child, run_id).unwrap();
    let coordinator = {
        let runner = harness.runner.clone();
        let execution = execution.clone();
        let child = child.clone();
        tokio::spawn(async move {
            let stopped =
                checkpoint_unstarted_cancellation(&runner, &execution, child, run_id).await;
            assert!(runner
                .finish_child_execution(&stopped, run_id, false)
                .await
                .is_err());
        })
    };
    assert!(harness
        .runner
        .track_child_task(&child.id, run_id, coordinator)
        .is_none());
    tokio::time::timeout(WAIT, async {
        while !lock(&harness.runner.coordinators)
            .iter()
            .all(|task| task.is_finished())
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        lock(&execution.stop).is_some(),
        "the no-work execution actually drained"
    );
    assert!(!execution.finalized.load(Ordering::Acquire));
    assert_eq!(harness.runner.admission.available_permits(), before - 1);
    let saved = harness
        .store
        .load_session(&child.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        saved.metadata["runtime.local_task.state"], "stopped",
        "failed publication must not erase confirmed physical stop"
    );
    assert!(!saved.metadata.contains_key("runtime.local_task.reason"));
    assert!(crate::execution::ChildCompletionSource::from_committed_session(&saved).is_none());
    registration.quarantine().await;
    harness.runner.shutdown().await.unwrap();
}

pub(super) mod skills;
