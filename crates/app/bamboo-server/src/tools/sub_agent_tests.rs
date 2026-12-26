#[path = "compact_shared_workspace_tests.rs"]
mod compact_shared_workspace_tests;

#[path = "idle_child_draft_tests.rs"]
mod idle_child_draft_tests;

#[path = "tagged_wait_registration_regression_tests.rs"]
mod tagged_wait_registration_regression_tests;

#[path = "sub_agent_model_routing_tests.rs"]
mod model_routing_tests;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, RwLock as StdRwLock};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, RwLock};

use serde_json::json;
use uuid::Uuid;

use bamboo_agent_core::tools::{
    Tool, ToolCtx, ToolError, ToolExecutionContext, ToolOutcome, ToolResult,
};
use bamboo_domain::session::runtime_state::ChildWaitPolicy;
use bamboo_domain::{
    ActorDirectoryPort, ActorLogicalState, SessionActivationDisposition, SessionActivationError,
    SessionActivationPort, SessionInboxPort,
};
use bamboo_engine::session_app::child_session;
use bamboo_engine::session_app::child_session::{
    ChildRunnerInfo, ChildSessionEntry, ChildSessionError, ChildSessionPort, DeleteChildResult,
};

use crate::app_state::{AgentRunner, AgentStatus};
use crate::tools::{ChildSessionAdapter, SubAgentTool};
use bamboo_agent_core::storage::Storage;
use bamboo_agent_core::tools::{ToolCall, ToolExecutor, ToolSchema};
use bamboo_agent_core::{AgentEvent, Message, Role, Session};
use bamboo_engine::execution::spawn::{SpawnContext, SpawnScheduler};
use bamboo_llm::{LLMError, LLMProvider, LLMStream};
use bamboo_metrics::collector::MetricsCollector;
use bamboo_metrics::storage::SqliteMetricsStorage;
use bamboo_skills::SkillManager;
use bamboo_storage::SessionStoreV2;

/// Invoke the `SubAgent` tool (a `Tool`, not an executor) and unwrap the
/// synchronous `Completed` outcome these tests expect, yielding the same
/// `ToolResult`/`ToolError` the pre-rewrite `execute_with_context` returned so
/// existing `.expect`/`.unwrap_err`/`is_ok`/`{:?}` assertions keep working.
async fn invoke_completed(
    tool: &SubAgentTool,
    args: serde_json::Value,
    ctx: ToolCtx,
) -> Result<ToolResult, ToolError> {
    match tool.invoke(args, ctx).await {
        Ok(ToolOutcome::Completed(result)) => Ok(result),
        Ok(_) => panic!("expected a Completed outcome"),
        Err(e) => Err(e),
    }
}

#[tokio::test]
async fn host_local_deploy_uses_durable_child_actor_and_canonical_inbox() {
    let harness = build_test_harness_with_storage(None, None, true).await;
    let store = harness.adapter.session_store.clone();
    let registry = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
    let deploy = crate::tools::DeployAgentTool::new(
        "ws://127.0.0.1:1",
        "unused",
        "/absent-bamboo",
        registry.clone(),
        Arc::new(RwLock::new(bamboo_config::Config::default())),
    )
    .with_actor_store(store.clone())
    .with_child_port(harness.adapter.clone());
    let ToolOutcome::Completed(created) = deploy
        .invoke(
            json!({
                "action": "deploy",
                "env": "local",
                "role": "worker",
                "workspace": harness.workspace_path,
            }),
            subagent_test_ctx(&harness.parent_session_id, "deploy-local-actor"),
        )
        .await
        .expect("local deploy creates a logical Child")
    else {
        panic!("deploy must complete synchronously");
    };
    let created: serde_json::Value = serde_json::from_str(&created.result).unwrap();
    let actor_id = created["id"].as_str().unwrap();
    assert!(actor_id.starts_with("actor-"));
    assert_eq!(created["status"], "cold");
    let child = store.load_session(actor_id).await.unwrap().unwrap();
    let actor = store.inspect_actor(actor_id).await.unwrap().actor;
    assert_eq!(actor.actor_id, child.id);
    assert_eq!(
        actor.parent_actor_id.as_deref(),
        Some(harness.parent_session_id.as_str())
    );
    assert_eq!(actor.state, ActorLogicalState::Cold);
    assert_eq!(
        child.metadata.get("deployment_kind").map(String::as_str),
        Some("legacy_logical")
    );
    assert!(
        registry.lock().await.is_empty(),
        "no private broker worker was launched"
    );

    let ToolOutcome::Completed(listed) = deploy
        .invoke(
            json!({"action": "list"}),
            subagent_test_ctx(&harness.parent_session_id, "list-local-actor"),
        )
        .await
        .unwrap()
    else {
        panic!("list must complete synchronously");
    };
    let listed: serde_json::Value = serde_json::from_str(&listed.result).unwrap();
    assert_eq!(
        listed["agents"].as_array().unwrap().len(),
        1,
        "ordinary SubAgent Child must stay out of deploy list"
    );
    assert_eq!(listed["agents"][0]["id"], actor_id);

    // Use a recording activation port so this verifies durable admission
    // without launching the test harness's NoopProvider worker.
    let messenger = Arc::new(bamboo_engine::SessionMessenger::new(
        harness.storage.clone(),
        harness.session_inbox.clone(),
        Arc::new(RecordingActivation::default()),
    ));
    let ask = crate::tools::AskAgentTool::new("ws://127.0.0.1:1", "unused")
        .with_deployments(registry, store.clone())
        .with_messenger(messenger);
    let ToolOutcome::Completed(steered) = ask
        .invoke(
            json!({"target": actor_id, "mode": "steer", "question": "Handle only the assigned file"}),
            subagent_test_ctx(&harness.parent_session_id, "steer-local-actor"),
        )
        .await
        .expect("Root can steer its durable Child")
    else {
        panic!("steer must complete synchronously");
    };
    let steered: serde_json::Value = serde_json::from_str(&steered.result).unwrap();
    assert_eq!(steered["admitted"], true);
    assert_eq!(
        harness
            .session_inbox
            .inspect(actor_id)
            .await
            .unwrap()
            .pending,
        1
    );

    let ToolOutcome::Completed(stopped) = deploy
        .invoke(
            json!({"action": "stop", "id": actor_id}),
            subagent_test_ctx(&harness.parent_session_id, "stop-local-actor"),
        )
        .await
        .expect("Root can retire its Child")
    else {
        panic!("stop must complete synchronously");
    };
    let stopped: serde_json::Value = serde_json::from_str(&stopped.result).unwrap();
    assert_eq!(stopped["status"], "stopped");
    assert_eq!(
        store.inspect_actor(actor_id).await.unwrap().actor.state,
        ActorLogicalState::Retired
    );
    assert!(ask
        .invoke(
            json!({"target": actor_id, "mode": "steer", "question": "Another task"}),
            subagent_test_ctx(&harness.parent_session_id, "steer-retired-actor"),
        )
        .await
        .is_err());
}

#[tokio::test]
async fn retired_root_cannot_deploy_or_steer_durable_child() {
    let harness = build_test_harness_with_storage(None, None, true).await;
    let store = harness.adapter.session_store.clone();
    let registry = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
    let deploy = crate::tools::DeployAgentTool::new(
        "ws://127.0.0.1:1",
        "unused",
        "/absent-bamboo",
        registry.clone(),
        Arc::new(RwLock::new(bamboo_config::Config::default())),
    )
    .with_actor_store(store.clone())
    .with_child_port(harness.adapter.clone());
    let ToolOutcome::Completed(created) = deploy
        .invoke(
            json!({
                "action": "deploy",
                "env": "local",
                "role": "worker",
                "workspace": harness.workspace_path,
            }),
            subagent_test_ctx(&harness.parent_session_id, "deploy-before-root-retire"),
        )
        .await
        .expect("live Root creates a Child")
    else {
        panic!("deploy must complete synchronously");
    };
    let created: serde_json::Value = serde_json::from_str(&created.result).unwrap();
    let actor_id = created["id"].as_str().unwrap();
    store
        .retire_actor(&harness.parent_session_id, chrono::Utc::now())
        .await
        .expect("Root retirement persists");

    let messenger = Arc::new(bamboo_engine::SessionMessenger::new(
        harness.storage.clone(),
        harness.session_inbox.clone(),
        Arc::new(RecordingActivation::default()),
    ));
    let ask = crate::tools::AskAgentTool::new("ws://127.0.0.1:1", "unused")
        .with_deployments(registry, store.clone())
        .with_messenger(messenger);
    assert!(ask
        .invoke(
            json!({"target": actor_id, "mode": "steer", "question": "Work after retirement"}),
            subagent_test_ctx(&harness.parent_session_id, "steer-after-root-retire"),
        )
        .await
        .is_err());
    assert_eq!(
        harness
            .session_inbox
            .inspect(actor_id)
            .await
            .unwrap()
            .pending,
        0,
        "retired Root must not enqueue a Child message"
    );
    assert!(deploy
        .invoke(
            json!({"action": "deploy", "env": "local", "role": "worker", "workspace": harness.workspace_path}),
            subagent_test_ctx(&harness.parent_session_id, "deploy-after-root-retire"),
        )
        .await
        .is_err());
}

struct QuestionHostBound;

#[async_trait::async_trait]
impl bamboo_server_tools::ParentRequestReplyPort for QuestionHostBound {
    async fn resolve(
        &self,
        _: &str,
        _: &str,
        _: bamboo_domain::ParentRequestOption,
    ) -> Result<bamboo_server_tools::ParentRequestReplyReceipt, String> {
        Err("test question binding never grants permission".into())
    }
}

#[tokio::test]
async fn ask_parent_requires_host_bound_child_and_returns_agentic_clarification() {
    let harness = build_test_harness().await;
    let ask = json!({"intent":"ask_parent","message":"Which option?"});
    assert!(
        invoke_completed(
            &harness.tool,
            ask.clone(),
            subagent_test_ctx(&harness.child_session_id, "ask-parent-local"),
        )
        .await
        .is_err(),
        "unbound local tool cannot park a Child"
    );
    let tool = SubAgentTool::new(harness.adapter.clone(), harness.adapter.clone())
        .with_parent_request_replies(Arc::new(QuestionHostBound));
    assert!(
        invoke_completed(
            &tool,
            ask.clone(),
            subagent_test_ctx(&harness.parent_session_id, "ask-parent-root"),
        )
        .await
        .is_err(),
        "Root cannot ask itself"
    );
    let result = invoke_completed(
        &tool,
        ask.clone(),
        subagent_test_ctx(&harness.child_session_id, "ask-parent-child"),
    )
    .await
    .expect("Host-bound direct Child can ask");
    assert!(matches!(
        bamboo_agent_core::tools::try_parse_agentic_result(&result),
        Some(bamboo_agent_core::AgenticToolResult::NeedClarification { question, options })
            if question == "Which option?" && options.is_none()
    ));
    let mut child = harness
        .storage
        .load_session(&harness.child_session_id)
        .await
        .unwrap()
        .unwrap();
    child.set_subagent_type("planner");
    harness.storage.save_session(&child).await.unwrap();
    assert!(
        invoke_completed(
            &tool,
            ask.clone(),
            subagent_test_ctx(&harness.child_session_id, "ask-parent-planner"),
        )
        .await
        .is_err(),
        "planner Child cannot bypass its role through ask_parent"
    );
    child.set_subagent_type("guardian");
    harness.storage.save_session(&child).await.unwrap();
    assert!(
        invoke_completed(
            &tool,
            ask.clone(),
            subagent_test_ctx(&harness.child_session_id, "ask-parent-guardian"),
        )
        .await
        .is_err(),
        "guardian Child cannot bypass its role through ask_parent"
    );
    child.set_subagent_type("general");
    child.set_project_id_meta(bamboo_domain::ProjectId::new().to_string());
    harness.storage.save_session(&child).await.unwrap();
    assert!(
        invoke_completed(
            &tool,
            ask.clone(),
            subagent_test_ctx(&harness.child_session_id, "ask-parent-project-changed"),
        )
        .await
        .is_err(),
        "Child cannot ask after its Project diverges from the direct parent"
    );
    child.clear_project_id_meta();
    let other_parent = Session::new("different-root", "gpt-5");
    harness.storage.save_session(&other_parent).await.unwrap();
    child.parent_session_id = Some(other_parent.id.clone());
    harness.storage.save_session(&child).await.unwrap();
    assert!(
        invoke_completed(
            &tool,
            ask,
            subagent_test_ctx(&harness.child_session_id, "ask-parent-lineage-changed"),
        )
        .await
        .is_err(),
        "Child cannot ask after its direct-parent identity diverges from its Root"
    );
}

fn subagent_test_ctx(session_id: &str, tool_call_id: &str) -> ToolCtx {
    ToolExecutionContext {
        executing_supervisor: None,
        session_id: Some(session_id),
        root_session_id: None,
        tool_call_id,
        event_tx: None,
        available_tool_schemas: None,
        bypass_permissions: false,
        auto_approve_permissions: false,
        plan_read_only: false,
        can_async_resume: false,
        bash_completion_sink: None,
        pre_parsed_args: None,
    }
    .to_tool_ctx()
}

struct NoopProvider;

#[async_trait::async_trait]
impl LLMProvider for NoopProvider {
    async fn chat_stream(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> Result<LLMStream, LLMError> {
        Err(LLMError::Api("noop".to_string()))
    }
}

struct NoopToolExecutor;

#[async_trait::async_trait]
impl ToolExecutor for NoopToolExecutor {
    async fn execute(&self, _call: &ToolCall) -> std::result::Result<ToolResult, ToolError> {
        Err(ToolError::NotFound("noop".to_string()))
    }

    fn list_tools(&self) -> Vec<ToolSchema> {
        Vec::new()
    }
}

#[derive(Default)]
struct RecordingActivation {
    calls: AtomicUsize,
    target_observer: OnceLock<mpsc::UnboundedSender<String>>,
    failures_remaining: AtomicUsize,
    delegate: StdRwLock<Option<Arc<dyn SessionActivationPort>>>,
    forced_disposition: StdRwLock<Option<SessionActivationDisposition>>,
    pause_next: AtomicBool,
    activation_entered: tokio::sync::Notify,
    release_activation: tokio::sync::Notify,
}

impl RecordingActivation {
    fn fail_next(&self) {
        self.failures_remaining.fetch_add(1, Ordering::SeqCst);
    }

    fn set_delegate(&self, delegate: Arc<dyn SessionActivationPort>) {
        *self.delegate.write().unwrap() = Some(delegate);
    }

    fn force_disposition(&self, disposition: SessionActivationDisposition) {
        *self.forced_disposition.write().unwrap() = Some(disposition);
    }
}

#[async_trait::async_trait]
impl SessionActivationPort for RecordingActivation {
    async fn request_activation(
        &self,
        target_session_id: &str,
        inbox_generation: u64,
    ) -> Result<SessionActivationDisposition, SessionActivationError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(observer) = self.target_observer.get() {
            let _ = observer.send(target_session_id.to_owned());
        }
        if self.pause_next.swap(false, Ordering::SeqCst) {
            self.activation_entered.notify_one();
            self.release_activation.notified().await;
        }
        if self
            .failures_remaining
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok()
        {
            return Err(SessionActivationError::Internal(
                "injected activation failure".to_string(),
            ));
        }
        if let Some(disposition) = *self.forced_disposition.read().unwrap() {
            return Ok(disposition);
        }
        let delegate = self.delegate.read().unwrap().clone();
        match delegate {
            Some(delegate) => {
                delegate
                    .request_activation(target_session_id, inbox_generation)
                    .await
            }
            None => Ok(SessionActivationDisposition::ActiveNotified),
        }
    }
}

/// No-op child runner for these tool/adapter-level tests. Sub-agents always run
/// as actors now (the in-process spawn path was removed), but these tests
/// exercise the SubAgent tool + adapter + scheduler bookkeeping — event
/// emission, wait registration, queueing, manually-seeded runner state — not
/// real child execution. Background runs resolve immediately as "completed".
struct NoopChildRunner;

#[async_trait::async_trait]
impl bamboo_engine::execution::spawn::ExternalChildRunner for NoopChildRunner {
    async fn validate_required_child_context_route(
        &self,
        _session: &Session,
    ) -> Result<(), String> {
        // This fixture admits local children without executing them. Named
        // profiles use the same bookkeeping path with required context.
        Ok(())
    }

    async fn should_handle(&self, _session: &Session) -> bool {
        true
    }

    async fn execute_external_child(
        &self,
        _session: &mut Session,
        _job: &bamboo_engine::execution::spawn::SpawnJob,
        _event_tx: tokio::sync::mpsc::Sender<AgentEvent>,
        _cancel_token: tokio_util::sync::CancellationToken,
    ) -> bamboo_engine::runner::Result<()> {
        Ok(())
    }
}

struct QueueBoundaryHook {
    before_child: String,
    before_once: AtomicBool,
    before_entered: Arc<tokio::sync::Semaphore>,
    before_release: Arc<tokio::sync::Semaphore>,
    during_child: String,
    during_once: AtomicBool,
    during_entered: Arc<tokio::sync::Semaphore>,
    during_release: Arc<tokio::sync::Semaphore>,
}

impl bamboo_engine::execution::ChildRunLaunchHook for QueueBoundaryHook {
    fn before_child_launch(
        &self,
        _job: &bamboo_engine::execution::spawn::SpawnJob,
        _child_events: broadcast::Sender<AgentEvent>,
    ) {
    }

    fn before_queued_dequeue(
        &self,
        job: &bamboo_engine::execution::spawn::SpawnJob,
    ) -> futures::future::BoxFuture<'static, ()> {
        let matches = job.child_session_id == self.before_child
            && self.before_once.swap(false, Ordering::SeqCst);
        let entered = self.before_entered.clone();
        let release = self.before_release.clone();
        Box::pin(async move {
            if matches {
                entered.add_permits(1);
                release
                    .acquire()
                    .await
                    .expect("release queue barrier")
                    .forget();
            }
        })
    }

    fn before_queued_reservation(
        &self,
        job: &bamboo_engine::execution::spawn::SpawnJob,
    ) -> futures::future::BoxFuture<'static, ()> {
        let matches = job.child_session_id == self.during_child
            && self.during_once.swap(false, Ordering::SeqCst);
        let entered = self.during_entered.clone();
        let release = self.during_release.clone();
        Box::pin(async move {
            if matches {
                entered.add_permits(1);
                release
                    .acquire()
                    .await
                    .expect("release reservation barrier")
                    .forget();
            }
        })
    }
}

// These current-thread Tokio tests can restart a harness on the same home.
// The scheduler and blocking SQLite tasks may outlive the harness. Keep the
// guards on the test thread until its runtime has shut down, even on unwind.
thread_local! {
    static TEST_HOMES: std::cell::RefCell<Vec<tempfile::TempDir>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

fn new_test_home() -> PathBuf {
    let home = tempfile::Builder::new()
        .prefix(&format!("bamboo-sub-agent-test-{}", Uuid::new_v4()))
        .rand_bytes(0)
        .tempdir()
        .unwrap();
    // The named-profile reader rejects symlinked path components. On macOS,
    // std::env::temp_dir() can start with /var, which aliases /private/var.
    let path = home.path().canonicalize().unwrap();
    TEST_HOMES.with_borrow_mut(|homes| homes.push(home));
    path
}

struct TestHarness {
    tool: SubAgentTool,
    adapter: Arc<ChildSessionAdapter>,
    storage: Arc<dyn Storage>,
    agent_runners: Arc<RwLock<HashMap<String, AgentRunner>>>,
    parent_session_id: String,
    child_session_id: String,
    parent_rx: broadcast::Receiver<AgentEvent>,
    notification_service: Arc<bamboo_notification::NotificationService>,
    session_inbox: Arc<dyn SessionInboxPort>,
    activation: Arc<RecordingActivation>,
    activation_router: Arc<bamboo_engine::SessionActivationRouter>,
    project_store: Arc<bamboo_projects::ProjectStore>,
    workspace_path: PathBuf,
}

impl TestHarness {
    async fn parent(&self) -> Session {
        self.storage
            .load_session(&self.parent_session_id)
            .await
            .unwrap()
            .unwrap()
    }

    async fn child(&self) -> Session {
        self.storage
            .load_session(&self.child_session_id)
            .await
            .unwrap()
            .unwrap()
    }

    fn steering_args(&self, message: &str, auto_run: bool) -> serde_json::Value {
        json!({
            "action": "send_message", "child_session_id": self.child_session_id,
            "message": message, "auto_run": auto_run, "interrupt_running": true,
        })
    }

    async fn inbox_generation(&self) -> u64 {
        self.session_inbox
            .inspect(&self.child_session_id)
            .await
            .unwrap()
            .generation
    }

    async fn provisional_waits(&self) -> Vec<bamboo_domain::PendingChildDeliveryWait> {
        self.parent()
            .await
            .agent_runtime_state
            .and_then(|state| state.waiting_for_children)
            .and_then(|mut wait| wait.provisional_deliveries.remove(&self.child_session_id))
            .unwrap_or_default()
    }
}

async fn build_test_harness() -> TestHarness {
    build_test_harness_with_resolver(None).await
}

#[test]
fn test_thread_releases_homes_after_runtime_shutdown_and_unwind() {
    for unwind in [false, true] {
        let (tx, rx) = std::sync::mpsc::channel();
        let result = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let harness = build_running_child_harness().await;
                    let home = harness.workspace_path.parent().unwrap().to_path_buf();
                    assert!(home.is_dir());
                    tx.send(home).unwrap();
                    if unwind {
                        panic!("simulate a failed assertion in a sub-agent test");
                    }
                });
        })
        .join();
        let home = rx.recv().unwrap();
        assert_eq!(result.is_err(), unwind);
        assert!(!home.try_exists().unwrap(), "leaked {}", home.display());
    }
}

async fn build_running_child_harness() -> TestHarness {
    build_test_harness_with_hook(None, None, true, None, true).await
}

async fn build_test_harness_with_resolver(
    subagent_model_resolver: crate::tools::OptionalSubagentModelResolver,
) -> TestHarness {
    build_test_harness_with_options(subagent_model_resolver, None).await
}

async fn build_test_harness_with_options(
    subagent_model_resolver: crate::tools::OptionalSubagentModelResolver,
    workspace_resolver: Option<bamboo_agent_core::workspace_state::WorkspaceResolver>,
) -> TestHarness {
    build_test_harness_with_storage(subagent_model_resolver, workspace_resolver, false).await
}

async fn build_test_harness_with_storage(
    subagent_model_resolver: crate::tools::OptionalSubagentModelResolver,
    workspace_resolver: Option<bamboo_agent_core::workspace_state::WorkspaceResolver>,
    use_v2_storage: bool,
) -> TestHarness {
    build_test_harness_with_hook(
        subagent_model_resolver,
        workspace_resolver,
        use_v2_storage,
        None,
        false,
    )
    .await
}

async fn build_test_harness_with_hook(
    subagent_model_resolver: crate::tools::OptionalSubagentModelResolver,
    workspace_resolver: Option<bamboo_agent_core::workspace_state::WorkspaceResolver>,
    use_v2_storage: bool,
    launch_hook: Option<Arc<dyn bamboo_engine::execution::ChildRunLaunchHook>>,
    initial_child_running: bool,
) -> TestHarness {
    assemble_test_harness(
        new_test_home(),
        subagent_model_resolver,
        workspace_resolver,
        use_v2_storage,
        launch_hook,
        Some(initial_child_running),
    )
    .await
}

async fn assemble_test_harness(
    bamboo_home: PathBuf,
    subagent_model_resolver: crate::tools::OptionalSubagentModelResolver,
    workspace_resolver: Option<bamboo_agent_core::workspace_state::WorkspaceResolver>,
    use_v2_storage: bool,
    launch_hook: Option<Arc<dyn bamboo_engine::execution::ChildRunLaunchHook>>,
    initial_child_running: Option<bool>,
) -> TestHarness {
    let workspace_path = bamboo_home.join("workspace");
    tokio::fs::create_dir_all(&workspace_path).await.unwrap();
    let workspace_path = tokio::fs::canonicalize(workspace_path).await.unwrap();

    let session_store = Arc::new(SessionStoreV2::new(bamboo_home.clone()).await.unwrap());
    let project_store =
        Arc::new(bamboo_projects::ProjectStore::open(&bamboo_home).expect("Project store"));
    let storage: Arc<dyn Storage> = if use_v2_storage {
        session_store.clone()
    } else {
        let storage_dir = bamboo_home.join("storage");
        tokio::fs::create_dir_all(&storage_dir).await.unwrap();
        let jsonl = bamboo_storage::JsonlStorage::new(&storage_dir);
        jsonl.init().await.unwrap();
        Arc::new(jsonl)
    };
    let persistence = Arc::new(bamboo_storage::LockedSessionStore::new(storage.clone()));

    let metrics_storage = Arc::new(SqliteMetricsStorage::new(bamboo_home.join("metrics.db")));
    let metrics_collector = MetricsCollector::spawn(metrics_storage, 7);

    let sessions_cache: bamboo_engine::SessionCache = Arc::default();
    let agent_runners = Arc::new(RwLock::new(HashMap::new()));
    let session_event_senders = Arc::new(RwLock::new(HashMap::<
        String,
        broadcast::Sender<AgentEvent>,
    >::new()));

    let parent_session_id = "root-session".to_string();
    let child_session_id = "child-session".to_string();
    let (parent_tx, parent_rx) = broadcast::channel(1000);
    {
        let mut senders = session_event_senders.write().await;
        senders.insert(parent_session_id.clone(), parent_tx);
    }

    if let Some(initial_child_running) = initial_child_running {
        let mut parent = Session::new(parent_session_id.clone(), "gpt-5");
        parent.title = "Root".to_string();
        storage.save_session(&parent).await.unwrap();
        session_store.save_session(&parent).await.unwrap();

        let mut child =
            Session::new_child_of(child_session_id.clone(), &parent, "gpt-5", "Child session");
        child.metadata.insert(
            "last_run_status".to_string(),
            if initial_child_running {
                "running"
            } else {
                "completed"
            }
            .to_string(),
        );
        child.add_message(Message::system("child system"));
        child.add_message(Message::user("initial assignment"));
        child.add_message(Message::assistant("initial answer", None));
        storage.save_session(&child).await.unwrap();
        session_store.save_session(&child).await.unwrap();
    }

    let session_inbox: Arc<dyn SessionInboxPort> = Arc::new(bamboo_storage::FileSessionInbox::new(
        session_store.clone(),
        bamboo_domain::SessionInboxLimits::default(),
    ));
    let activation_router = bamboo_engine::SessionActivationRouter::new();
    let activation = Arc::new(RecordingActivation::default());
    let activation_port: Arc<dyn SessionActivationPort> = activation.clone();
    let session_messenger = Arc::new(bamboo_engine::SessionMessenger::new(
        storage.clone(),
        session_inbox.clone(),
        activation_port,
    ));

    let config = Arc::new(RwLock::new(bamboo_llm::Config::default()));
    let provider: Arc<dyn LLMProvider> = Arc::new(NoopProvider);
    let mut providers = HashMap::new();
    providers.insert("test".to_string(), provider.clone());
    let provider_registry = Arc::new(bamboo_llm::ProviderRegistry::new(
        providers,
        "test".to_string(),
    ));
    let provider_router = Arc::new(bamboo_llm::ProviderModelRouter::new(
        provider_registry.clone(),
    ));
    let agent_runtime = Arc::new(
        bamboo_engine::Agent::builder()
            .storage(storage.clone())
            .persistence(persistence.clone())
            .session_inbox(session_inbox.clone())
            .activation_router(activation_router.clone())
            .session_messenger(session_messenger.clone())
            .attachment_reader(session_store.clone())
            .skill_manager(Arc::new(SkillManager::new()))
            .metrics_collector(metrics_collector)
            .config(config.clone())
            .provider(provider)
            .default_tools(Arc::new(NoopToolExecutor))
            .build()
            .expect("test agent should be fully configured"),
    );

    // Real notification service + relay deps (not stubbed): the scheduler's
    // canonical launch hook owns observer setup for both queued child creates
    // and reserved idle SessionInbox activation.
    let notification_service = Arc::new(bamboo_notification::NotificationService::new(
        bamboo_home.join("notification_preferences.json"),
    ));
    let notification_relay_deps = crate::app_state::session_events::NotificationRelayDeps {
        notification_service: notification_service.clone(),
        session_event_senders: session_event_senders.clone(),
        session_watchers: crate::app_state::watchers::SessionWatchers::new(),
        config: config.clone(),
    };

    let completion_coordinator = Arc::new(bamboo_engine::ChildCompletionCoordinator::new(
        storage.clone(),
        persistence.clone(),
        sessions_cache.clone(),
        agent_runners.clone(),
        session_event_senders.clone(),
        agent_runtime.clone(),
        config.clone(),
        provider_registry,
        provider_router.clone(),
        bamboo_home.clone(),
        None,
    ));
    // Match AppState: the scheduler owns the coordinator, which owns the agent
    // and its router. A strong reference here would keep the stores alive.
    let host_spawner = Arc::downgrade(&completion_coordinator);
    activation_router.set_host_spawner(host_spawner).await;
    let scheduler = Arc::new(SpawnScheduler::new(SpawnContext {
        agent: agent_runtime,
        tools: Arc::new(NoopToolExecutor),
        sessions_cache: sessions_cache.clone(),
        agent_runners: agent_runners.clone(),
        session_event_senders: session_event_senders.clone(),
        external_child_runner: Arc::new(NoopChildRunner),
        provider_router: Some(provider_router),
        app_data_dir: Some(bamboo_home.clone()),
        completion_handler: Some(completion_coordinator.clone()),
        child_run_launch_hook: launch_hook.or_else(|| {
            Some(Arc::new(
                crate::app_state::session_events::NotificationRelayLaunchHook::new(
                    notification_relay_deps,
                ),
            ))
        }),
        account_feed_inbox: None,
    }));
    completion_coordinator.set_spawn_scheduler(&scheduler).await;
    activation.set_delegate(activation_router.clone());

    let adapter = Arc::new(ChildSessionAdapter {
        browser: None,
        session_store,
        storage: storage.clone(),
        persistence,
        session_messenger: Some(session_messenger),
        scheduler: super::child_session_adapter::SchedulerBinding::Standalone(scheduler),
        sessions_cache,
        agent_runners: agent_runners.clone(),
        session_event_senders,
        subagent_model_resolver,
        config,
        project_store: Some(project_store.clone()),
        workspace_resolver: workspace_resolver.unwrap_or_else(
            bamboo_agent_core::workspace_state::WorkspaceResolver::from_process_globals,
        ),
        parent_wait_slots: Arc::new(dashmap::DashMap::new()),
        recovered_launches: Arc::new(dashmap::DashMap::new()),
    });
    let tool = SubAgentTool::new(adapter.clone(), adapter.clone());

    TestHarness {
        tool,
        adapter,
        storage,
        agent_runners,
        parent_session_id,
        child_session_id,
        parent_rx,
        notification_service,
        session_inbox,
        activation,
        activation_router,
        project_store,
        workspace_path,
    }
}

/// A scheduler/SessionInbox gate that makes the fast-completion ordering
/// deterministic: a child is allowed to activate only after its parent's
/// wait can already be read from durable storage. It can also fail a launch
/// at that exact boundary to exercise per-child wait compensation.
struct WaitOrderPort {
    inner: Arc<ChildSessionAdapter>,
    storage: Arc<dyn Storage>,
    reject_builtin_route: AtomicBool,
    fail_launch: AtomicBool,
    checked_launches: AtomicUsize,
    hold_first_enqueue: AtomicBool,
    hold_before_admission: AtomicBool,
    hold_message_delivery: AtomicBool,
    hold_running_probe: AtomicBool,
    hold_after_interrupt: AtomicBool,
    expect_wait_on_enqueue: AtomicBool,
    hold_wait_after_persist: AtomicBool,
    fail_wait_after_persist: AtomicBool,
    fail_wait_rollback: AtomicBool,
    fail_wait_confirmation: AtomicBool,
    first_enqueue_entered: tokio::sync::Notify,
    release_first_enqueue: tokio::sync::Notify,
    message_delivery_entered: tokio::sync::Notify,
    message_delivery_cancelled: tokio::sync::Notify,
    running_probe_entered: tokio::sync::Notify,
    release_running_probe: tokio::sync::Notify,
    interrupt_completed: tokio::sync::Notify,
    release_interrupt: tokio::sync::Notify,
    wait_persisted: tokio::sync::Notify,
    release_wait: tokio::sync::Notify,
    last_wait_child_id: StdRwLock<Option<String>>,
    last_admit_child_id: StdRwLock<Option<String>>,
    skip_successful_enqueue: AtomicBool,
    parent_load_count: AtomicUsize,
    clear_wait_after_second_parent_load: AtomicBool,
}

impl WaitOrderPort {
    fn new(inner: Arc<ChildSessionAdapter>, storage: Arc<dyn Storage>) -> Self {
        Self {
            inner,
            storage,
            reject_builtin_route: AtomicBool::new(false),
            fail_launch: AtomicBool::new(false),
            checked_launches: AtomicUsize::new(0),
            hold_first_enqueue: AtomicBool::new(false),
            hold_before_admission: AtomicBool::new(false),
            hold_message_delivery: AtomicBool::new(false),
            hold_running_probe: AtomicBool::new(false),
            hold_after_interrupt: AtomicBool::new(false),
            expect_wait_on_enqueue: AtomicBool::new(true),
            hold_wait_after_persist: AtomicBool::new(false),
            fail_wait_after_persist: AtomicBool::new(false),
            fail_wait_rollback: AtomicBool::new(false),
            fail_wait_confirmation: AtomicBool::new(false),
            first_enqueue_entered: tokio::sync::Notify::new(),
            release_first_enqueue: tokio::sync::Notify::new(),
            message_delivery_entered: tokio::sync::Notify::new(),
            message_delivery_cancelled: tokio::sync::Notify::new(),
            running_probe_entered: tokio::sync::Notify::new(),
            release_running_probe: tokio::sync::Notify::new(),
            interrupt_completed: tokio::sync::Notify::new(),
            release_interrupt: tokio::sync::Notify::new(),
            wait_persisted: tokio::sync::Notify::new(),
            release_wait: tokio::sync::Notify::new(),
            last_wait_child_id: StdRwLock::new(None),
            last_admit_child_id: StdRwLock::new(None),
            skip_successful_enqueue: AtomicBool::new(false),
            parent_load_count: AtomicUsize::new(0),
            clear_wait_after_second_parent_load: AtomicBool::new(false),
        }
    }

    async fn assert_wait_armed(&self, parent_id: &str, child_id: &str) {
        let parent = self
            .storage
            .load_session(parent_id)
            .await
            .expect("load durable parent")
            .expect("parent exists");
        let wait = parent
            .agent_runtime_state
            .as_ref()
            .and_then(|state| state.waiting_for_children.as_ref())
            .expect("wait must be durable before child activation");
        assert!(
            wait.child_session_ids.iter().any(|id| id == child_id),
            "child {child_id} could complete before its parent wait was armed"
        );
        self.checked_launches.fetch_add(1, Ordering::SeqCst);
    }

    async fn hold_message_at_admission(&self) {
        if self.hold_message_delivery.swap(false, Ordering::SeqCst) {
            struct SignalCancellation<'a>(&'a tokio::sync::Notify);
            impl Drop for SignalCancellation<'_> {
                fn drop(&mut self) {
                    self.0.notify_one();
                }
            }

            let _signal = SignalCancellation(&self.message_delivery_cancelled);
            self.message_delivery_entered.notify_one();
            std::future::pending::<()>().await;
        }
    }

    fn maybe_fail_launch(&self) -> Result<(), ChildSessionError> {
        if self.fail_launch.load(Ordering::SeqCst) {
            Err(ChildSessionError::Execution(
                "injected launch failure".to_string(),
            ))
        } else {
            Ok(())
        }
    }
}

#[async_trait::async_trait]
impl ChildSessionPort for WaitOrderPort {
    async fn max_spawn_depth(&self) -> u32 {
        self.inner.max_spawn_depth().await
    }

    async fn validate_child_model(&self, child: &Session) -> Result<(), ChildSessionError> {
        self.inner.validate_child_model(child).await
    }

    async fn resolve_named_profile(
        &self,
        parent: &Session,
        name: &str,
    ) -> Result<Option<child_session::named_profile::ResolvedChildProfile>, ChildSessionError> {
        self.inner.resolve_named_profile(parent, name).await
    }

    async fn validate_required_child_context_route(
        &self,
        runtime_metadata: &HashMap<String, String>,
        subagent_type: &str,
    ) -> Result<(), ChildSessionError> {
        if self.reject_builtin_route.load(Ordering::SeqCst) {
            return Err(ChildSessionError::Execution(
                "selected route lacks built-in support".into(),
            ));
        }
        self.inner
            .validate_required_child_context_route(runtime_metadata, subagent_type)
            .await
    }

    async fn validate_child_workspace(
        &self,
        project_id: Option<&bamboo_domain::ProjectId>,
        requested_workspace: &str,
    ) -> Result<String, ChildSessionError> {
        self.inner
            .validate_child_workspace(project_id, requested_workspace)
            .await
    }

    fn publish_child_workspace(
        &self,
        session_id: &str,
        workspace: PathBuf,
        source: &str,
    ) -> PathBuf {
        self.inner
            .publish_child_workspace(session_id, workspace, source)
    }

    async fn load_root_session(&self, root_id: &str) -> Result<Session, ChildSessionError> {
        let parent = self.inner.load_root_session(root_id).await?;
        let load_index = self.parent_load_count.fetch_add(1, Ordering::SeqCst);
        if self
            .clear_wait_after_second_parent_load
            .load(Ordering::SeqCst)
            && load_index == 1
        {
            let child_id = parent
                .agent_runtime_state
                .as_ref()
                .and_then(|runtime| runtime.waiting_for_children.as_ref())
                .and_then(|wait| wait.child_session_ids.first())
                .cloned()
                .expect("test parent has a pre-existing child wait");
            self.inner
                .rollback_parent_wait_for_child(root_id, &child_id)
                .await?;
        }
        Ok(parent)
    }

    async fn load_child_for_parent(
        &self,
        parent_id: &str,
        child_id: &str,
    ) -> Result<Session, ChildSessionError> {
        self.inner.load_child_for_parent(parent_id, child_id).await
    }

    async fn save_child_session(&self, child: &mut Session) -> Result<(), ChildSessionError> {
        self.inner.save_child_session(child).await
    }

    async fn update_child_session(
        &self,
        parent_id: &str,
        child_id: &str,
        update: child_session::ChildSessionUpdate,
    ) -> Result<(Session, usize), ChildSessionError> {
        self.inner
            .update_child_session(parent_id, child_id, update)
            .await
    }

    async fn append_draft_child_message(
        &self,
        parent_id: &str,
        child_id: &str,
        message: &str,
    ) -> Result<Session, ChildSessionError> {
        self.inner
            .append_draft_child_message(parent_id, child_id, message)
            .await
    }

    async fn save_child_session_authoritative_flags(
        &self,
        child: &mut Session,
    ) -> Result<(), ChildSessionError> {
        self.inner
            .save_child_session_authoritative_flags(child)
            .await
    }

    async fn send_session_message(
        &self,
        source_session_id: &str,
        target_session_id: &str,
        message: &str,
        idempotency_key: Option<&str>,
    ) -> Result<child_session::ChildSessionMessageDelivery, ChildSessionError> {
        self.send_session_message_with_gate(
            source_session_id,
            target_session_id,
            message,
            idempotency_key,
            None,
        )
        .await
    }

    async fn send_session_message_with_gate(
        &self,
        source_session_id: &str,
        target_session_id: &str,
        message: &str,
        idempotency_key: Option<&str>,
        gate: Option<&bamboo_domain::AdmissionGate>,
    ) -> Result<child_session::ChildSessionMessageDelivery, ChildSessionError> {
        self.assert_wait_armed(source_session_id, target_session_id)
            .await;
        self.hold_message_at_admission().await;
        self.maybe_fail_launch()?;
        self.inner
            .send_session_message_with_gate(
                source_session_id,
                target_session_id,
                message,
                idempotency_key,
                gate,
            )
            .await
    }

    async fn send_background_child_chat(
        &self,
        source_session_id: &str,
        target_session_id: &str,
        message: &str,
        idempotency_key: Option<&str>,
        gate: Option<&bamboo_domain::AdmissionGate>,
    ) -> Result<(child_session::ChildSessionMessageDelivery, bool), ChildSessionError> {
        self.hold_message_at_admission().await;
        self.maybe_fail_launch()?;
        self.inner
            .send_background_child_chat(
                source_session_id,
                target_session_id,
                message,
                idempotency_key,
                gate,
            )
            .await
    }

    async fn is_child_running(&self, child_id: &str) -> bool {
        let running = self.inner.is_child_running(child_id).await;
        if self.hold_running_probe.swap(false, Ordering::SeqCst) {
            self.running_probe_entered.notify_one();
            self.release_running_probe.notified().await;
        }
        running
    }

    async fn list_children(&self, parent_id: &str) -> Vec<ChildSessionEntry> {
        self.inner.list_children(parent_id).await
    }

    async fn enqueue_child_run(
        &self,
        parent: &Session,
        child: &Session,
    ) -> Result<(), ChildSessionError> {
        self.admit_child_run(parent, child, None).await.map(|_| ())
    }

    async fn admit_child_run(
        &self,
        parent: &Session,
        child: &Session,
        gate: Option<&bamboo_domain::AdmissionGate>,
    ) -> Result<bamboo_domain::AdmissionCommit<()>, ChildSessionError> {
        *self.last_admit_child_id.write().unwrap() = Some(child.id.clone());
        if self.expect_wait_on_enqueue.load(Ordering::SeqCst) {
            self.assert_wait_armed(&parent.id, &child.id).await;
        }
        if self.hold_before_admission.swap(false, Ordering::SeqCst) {
            self.first_enqueue_entered.notify_one();
            self.release_first_enqueue.notified().await;
        }
        if self.hold_first_enqueue.swap(false, Ordering::SeqCst) {
            self.first_enqueue_entered.notify_one();
            self.release_first_enqueue.notified().await;
            return Err(ChildSessionError::Execution(
                "injected first launch failure".to_string(),
            ));
        }
        self.maybe_fail_launch()?;
        if self.skip_successful_enqueue.load(Ordering::SeqCst) {
            return Ok(bamboo_domain::AdmissionCommit::Committed(()));
        }
        self.inner.admit_child_run(parent, child, gate).await
    }

    async fn cancel_child_run_and_wait(&self, child_id: &str) -> Result<(), ChildSessionError> {
        self.inner.cancel_child_run_and_wait(child_id).await?;
        if self.hold_after_interrupt.swap(false, Ordering::SeqCst) {
            self.interrupt_completed.notify_one();
            self.release_interrupt.notified().await;
        }
        Ok(())
    }

    async fn delete_child_session(
        &self,
        parent_id: &str,
        child_id: &str,
    ) -> Result<DeleteChildResult, ChildSessionError> {
        self.inner.delete_child_session(parent_id, child_id).await
    }

    async fn get_child_runner_info(&self, child_id: &str) -> Option<ChildRunnerInfo> {
        self.inner.get_child_runner_info(child_id).await
    }

    async fn register_parent_wait_for_child(
        &self,
        parent_session_id: &str,
        child_session_id: &str,
        tool_call_id: Option<&str>,
    ) -> Result<(), ChildSessionError> {
        *self.last_wait_child_id.write().unwrap() = Some(child_session_id.to_string());
        self.inner
            .register_parent_wait_for_child(parent_session_id, child_session_id, tool_call_id)
            .await?;
        if self.hold_wait_after_persist.swap(false, Ordering::SeqCst) {
            self.wait_persisted.notify_one();
            self.release_wait.notified().await;
        }
        if self.fail_wait_after_persist.swap(false, Ordering::SeqCst) {
            return Err(ChildSessionError::Execution(
                "injected parent wait acknowledgement failure".to_string(),
            ));
        }
        Ok(())
    }

    async fn arm_parent_delivery_wait(
        &self,
        parent: &Session,
        child_id: &str,
        attempt: &bamboo_domain::ChildDeliveryWaitAttempt,
    ) -> Result<(), ChildSessionError> {
        *self.last_wait_child_id.write().unwrap() = Some(child_id.to_string());
        self.inner
            .arm_parent_delivery_wait(parent, child_id, attempt)
            .await?;
        if self.hold_wait_after_persist.swap(false, Ordering::SeqCst) {
            self.wait_persisted.notify_one();
            self.release_wait.notified().await;
        }
        if self.fail_wait_after_persist.swap(false, Ordering::SeqCst) {
            return Err(ChildSessionError::Execution(
                "injected parent wait acknowledgement failure".to_string(),
            ));
        }
        Ok(())
    }

    async fn update_parent_delivery_wait(
        &self,
        parent: &Session,
        child_id: &str,
        attempt: &bamboo_domain::ChildDeliveryWaitAttempt,
        update: bamboo_domain::ChildDeliveryWaitUpdate,
    ) -> Result<bamboo_domain::ChildDeliveryWaitOutcome, ChildSessionError> {
        if update == bamboo_domain::ChildDeliveryWaitUpdate::ActivationReserved
            && self.fail_wait_confirmation.swap(false, Ordering::SeqCst)
        {
            return Err(ChildSessionError::Execution(
                "injected wait confirmation error".into(),
            ));
        }
        if update == bamboo_domain::ChildDeliveryWaitUpdate::ReleaseUnreserved
            && self.fail_wait_rollback.swap(false, Ordering::SeqCst)
        {
            return Err(ChildSessionError::Execution(
                "injected parent wait rollback failure".into(),
            ));
        }
        self.inner
            .update_parent_delivery_wait(parent, child_id, attempt, update)
            .await
    }

    async fn rollback_parent_wait_for_child(
        &self,
        parent_session_id: &str,
        child_session_id: &str,
    ) -> Result<(), ChildSessionError> {
        if self.fail_wait_rollback.swap(false, Ordering::SeqCst) {
            return Err(ChildSessionError::Execution(
                "injected parent wait rollback failure".to_string(),
            ));
        }
        self.inner
            .rollback_parent_wait_for_child(parent_session_id, child_session_id)
            .await
    }

    async fn register_parent_wait_for_children(
        &self,
        parent_session_id: &str,
        child_session_ids: &[String],
        policy: ChildWaitPolicy,
    ) -> Result<usize, ChildSessionError> {
        self.inner
            .register_parent_wait_for_children(parent_session_id, child_session_ids, policy)
            .await
    }

    async fn register_parent_wait_for_children_tagged(
        &self,
        parent_session_id: &str,
        child_session_ids: &[String],
        policy: ChildWaitPolicy,
        tool_call_id: &str,
    ) -> Result<usize, ChildSessionError> {
        self.inner
            .register_parent_wait_for_children_tagged(
                parent_session_id,
                child_session_ids,
                policy,
                tool_call_id,
            )
            .await
    }

    async fn active_child_ids(&self, parent_session_id: &str) -> Vec<String> {
        self.inner.active_child_ids(parent_session_id).await
    }

    async fn terminal_child_ids(
        &self,
        parent_session_id: &str,
        candidates: &[String],
    ) -> Vec<(String, String)> {
        self.inner
            .terminal_child_ids(parent_session_id, candidates)
            .await
    }

    async fn find_resident_child(
        &self,
        root_session_id: &str,
        resident_name: &str,
    ) -> Option<String> {
        self.inner
            .find_resident_child(root_session_id, resident_name)
            .await
    }

    async fn ensure_child_indexed(&self, child_session_id: &str) {
        self.inner.ensure_child_indexed(child_session_id).await;
    }
}

fn synchronous_launch_args(action: &str, child_id: &str, workspace: &str) -> serde_json::Value {
    match action {
        "create" => json!({
            "action": "create",
            "title": "Fast child",
            "responsibility": "Return immediately",
            "prompt": "Return immediately",
            "workspace": workspace,
            "wait": true,
        }),
        "update" => json!({
            "action": "update",
            "child_session_id": child_id,
            "responsibility": "Return immediately",
            "subagent_type": "worker",
            "prompt": "Return immediately",
            "auto_run": true,
        }),
        "run" => json!({"action": "run", "child_session_id": child_id}),
        "send_message" => json!({
            "action": "send_message",
            "child_session_id": child_id,
            "message": "Return immediately",
        }),
        other => panic!("unexpected synchronous action: {other}"),
    }
}

#[tokio::test]
async fn disabled_suspension_blocks_normalized_subagent_launch_and_wait_before_parent_lookup() {
    use bamboo_agent_core::tools::{with_suspension_disabled, FunctionCall};
    let harness = build_test_harness_with_storage(None, None, true).await;
    let port = Arc::new(WaitOrderPort::new(
        harness.adapter.clone(),
        harness.storage.clone(),
    ));
    let tools = crate::tools::OverlayToolExecutor::new(
        Arc::new(bamboo_tools::BuiltinToolExecutor::new()),
        Arc::new(SubAgentTool::new(port.clone(), harness.adapter.clone())),
    );
    let child = &harness.child_session_id;
    let cases = [
        json!({"message":"Perform the complete bounded task."}),
        json!({"action":"create","title":"bounded","prompt":"Do the task.","auto_run":false}),
        json!({"action":"run","child_session_id":child}),
        json!({"action":"wait","child_session_ids":[child]}),
        json!({"message":"Continue the task.","target":child}),
        json!({"action":"update","child_session_id":child,"prompt":"Update the task.","auto_run":true}),
        json!({"action":"update","child_session_id":child,"prompt":"Update the task.","auto_run":false}),
        json!({"action":"send_message","child_session_id":child,"message":"Continue the task.","auto_run":false}),
    ];
    for name in ["SubAgent", "default::SubAgent", "sub_session_manager"] {
        for args in &cases {
            let call = ToolCall {
                id: "suspension-child-call".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: name.into(),
                    arguments: args.to_string(),
                },
            };
            let ctx = ctx_for(&harness.parent_session_id, "suspension-child-call");
            let result =
                with_suspension_disabled(tools.execute_with_context_outcome(&call, ctx)).await;
            assert!(
                matches!(result, Err(ToolError::Execution(ref reason)) if reason.contains("suspension_disabled")),
                "{name} {args}: {result:?}"
            );
        }
    }
    assert_eq!(port.parent_load_count.load(Ordering::SeqCst), 0);
    assert_eq!(harness.activation.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn disabled_suspension_keeps_subagent_read_and_cancel_authority_paths() {
    use bamboo_agent_core::tools::with_suspension_disabled;
    let harness = build_test_harness_with_storage(None, None, true).await;
    let ctx = || subagent_test_ctx(&harness.parent_session_id, "suspension-child-read");
    for args in [
        json!({"intent":"inspect"}),
        json!({"action":"get","child_session_id":harness.child_session_id}),
    ] {
        let result = with_suspension_disabled(invoke_completed(&harness.tool, args, ctx()))
            .await
            .unwrap();
        assert!(result.success);
    }
    let error = with_suspension_disabled(invoke_completed(
        &harness.tool,
        json!({"action":"cancel","child_session_id":"missing"}),
        ctx(),
    ))
    .await
    .unwrap_err();
    assert!(error.to_string().contains("missing"), "{error}");
}

#[tokio::test]
async fn synchronous_subagent_paths_arm_wait_before_a_fast_child_can_activate() {
    for action in ["create", "update", "run", "send_message"] {
        let harness = build_test_harness_with_storage(None, None, true).await;
        let port = Arc::new(WaitOrderPort::new(
            harness.adapter.clone(),
            harness.storage.clone(),
        ));
        let tool = SubAgentTool::new(port.clone(), harness.adapter.clone());
        let args = synchronous_launch_args(
            action,
            &harness.child_session_id,
            &harness.workspace_path.to_string_lossy(),
        );
        let result = invoke_completed(
            &tool,
            args,
            subagent_test_ctx(&harness.parent_session_id, action),
        )
        .await
        .unwrap_or_else(|error| panic!("{action} launch failed: {error}"));
        assert_eq!(
            result.display_preference.as_deref(),
            Some("runtime_control:waiting_for_children"),
            "{action} must suspend after launch"
        );
        assert_eq!(
            port.checked_launches.load(Ordering::SeqCst),
            1,
            "{action} must cross the checked activation gate exactly once"
        );
    }
}

#[tokio::test]
async fn fast_synchronous_child_completion_clears_wait_and_queues_resume() {
    let mut harness = build_test_harness().await;
    let result = invoke_completed(
        &harness.tool,
        synchronous_launch_args(
            "create",
            &harness.child_session_id,
            &harness.workspace_path.to_string_lossy(),
        ),
        subagent_test_ctx(&harness.parent_session_id, "fast-completion"),
    )
    .await
    .expect("launch fast synchronous child");
    let payload: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    let child_id = payload["child_session_id"].as_str().unwrap();

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match harness.parent_rx.recv().await {
                Ok(AgentEvent::SubAgentCompleted {
                    child_session_id, ..
                }) if child_session_id == child_id => break,
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => panic!("parent stream closed"),
            }
        }
    })
    .await
    .expect("fast child must complete before the watchdog interval");

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let parent = harness
                .storage
                .load_session(&harness.parent_session_id)
                .await
                .unwrap()
                .unwrap();
            if parent
                .agent_runtime_state
                .as_ref()
                .and_then(|state| state.waiting_for_children.as_ref())
                .is_none()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("fast child completion must clear parent wait without watchdog");
    let resume_backlog = harness
        .session_inbox
        .inspect(&harness.parent_session_id)
        .await
        .expect("inspect parent resume inbox");
    assert!(
        resume_backlog.generation > 0,
        "completion must admit a parent resume message"
    );
}

#[tokio::test]
async fn concurrent_same_child_run_failure_cannot_rollback_successor_wait() {
    let harness = build_test_harness().await;
    let port = Arc::new(WaitOrderPort::new(
        harness.adapter.clone(),
        harness.storage.clone(),
    ));
    port.hold_first_enqueue.store(true, Ordering::SeqCst);
    port.skip_successful_enqueue.store(true, Ordering::SeqCst);
    let tool = Arc::new(SubAgentTool::new(port.clone(), harness.adapter.clone()));
    let parent_id = harness.parent_session_id.clone();
    let child_id = harness.child_session_id.clone();
    let workspace = harness.workspace_path.to_string_lossy().to_string();

    let first_entered = port.first_enqueue_entered.notified();
    let first_tool = tool.clone();
    let first_child = child_id.clone();
    let first_workspace = workspace.clone();
    let first_parent = parent_id.clone();
    let first = tokio::spawn(async move {
        invoke_completed(
            &first_tool,
            synchronous_launch_args("run", &first_child, &first_workspace),
            subagent_test_ctx(&first_parent, "same-child-first"),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), first_entered)
        .await
        .expect("first run reaches enqueue after arming wait");

    let second_tool = tool;
    let second_child = child_id.clone();
    let second_started = Arc::new(tokio::sync::Notify::new());
    let second_started_wait = second_started.notified();
    let second_started_signal = second_started.clone();
    let second = tokio::spawn(async move {
        second_started_signal.notify_one();
        invoke_completed(
            &second_tool,
            synchronous_launch_args("run", &second_child, &workspace),
            subagent_test_ctx(&parent_id, "same-child-second"),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), second_started_wait)
        .await
        .expect("second run task starts while first enqueue is held");
    let reached_second_enqueue = tokio::time::timeout(Duration::from_millis(150), async {
        loop {
            if port.checked_launches.load(Ordering::SeqCst) >= 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(
        reached_second_enqueue.is_err(),
        "second same-child run must wait until first launch compensates"
    );

    port.release_first_enqueue.notify_one();
    let first_error = first.await.unwrap().unwrap_err();
    assert!(format!("{first_error}").contains("injected first launch failure"));
    let second_result = second
        .await
        .unwrap()
        .expect("second run queues after rollback");
    assert_eq!(
        second_result.display_preference.as_deref(),
        Some("runtime_control:waiting_for_children")
    );
    let durable = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    assert!(durable
        .agent_runtime_state
        .as_ref()
        .and_then(|runtime| runtime.waiting_for_children.as_ref())
        .is_some_and(|wait| wait.child_session_ids.contains(&child_id)));
}

#[tokio::test]
async fn run_rechecks_terminal_child_after_already_running_race() {
    let harness = build_test_harness().await;
    // Simulate the narrow race where the runner is still published as running
    // while the durable child status has already become terminal.
    let mut runner = AgentRunner::new();
    runner.status = AgentStatus::Running;
    harness
        .agent_runners
        .write()
        .await
        .insert(harness.child_session_id.clone(), runner);

    let result = invoke_completed(
        &harness.tool,
        json!({"action": "run", "child_session_id": harness.child_session_id}),
        subagent_test_ctx(&harness.parent_session_id, "already-running-race"),
    )
    .await
    .expect("already-running run should return");
    let payload: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    assert_eq!(payload["status"], "already_terminal");
    assert_eq!(payload["last_run_status"], "completed");
    assert_ne!(
        result.display_preference.as_deref(),
        Some("runtime_control:waiting_for_children")
    );
    let parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    assert!(parent
        .agent_runtime_state
        .as_ref()
        .and_then(|state| state.waiting_for_children.as_ref())
        .is_none());
}

#[tokio::test]
async fn run_terminal_recheck_preserves_an_existing_wait_for_the_same_child() {
    let harness = build_test_harness().await;
    harness
        .adapter
        .register_parent_wait_for_child(
            &harness.parent_session_id,
            &harness.child_session_id,
            Some("original-wait"),
        )
        .await
        .expect("seed an existing child wait");

    // The runner is still published as active, while the durable child status
    // has become terminal. This Run call must not remove the earlier wait.
    let mut runner = AgentRunner::new();
    runner.status = AgentStatus::Running;
    harness
        .agent_runners
        .write()
        .await
        .insert(harness.child_session_id.clone(), runner);

    let result = invoke_completed(
        &harness.tool,
        json!({"action": "run", "child_session_id": harness.child_session_id}),
        subagent_test_ctx(&harness.parent_session_id, "second-run"),
    )
    .await
    .expect("already-running run should return");
    let payload: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    assert_eq!(payload["status"], "already_terminal");
    assert_ne!(
        result.display_preference.as_deref(),
        Some("runtime_control:waiting_for_children")
    );

    let parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    let wait = parent
        .agent_runtime_state
        .as_ref()
        .and_then(|state| state.waiting_for_children.as_ref())
        .expect("earlier child wait must remain armed");
    assert_eq!(wait.child_session_ids, [harness.child_session_id]);
    assert_eq!(
        wait.registered_by_tool_call_id.as_deref(),
        Some("original-wait")
    );
}

#[tokio::test]
async fn run_does_not_rearm_wait_cleared_after_parent_snapshot() {
    let harness = build_test_harness().await;
    harness
        .adapter
        .register_parent_wait_for_child(
            &harness.parent_session_id,
            &harness.child_session_id,
            Some("original-wait"),
        )
        .await
        .unwrap();
    let mut runner = AgentRunner::new();
    runner.status = AgentStatus::Running;
    harness
        .agent_runners
        .write()
        .await
        .insert(harness.child_session_id.clone(), runner);

    let port = Arc::new(WaitOrderPort::new(
        harness.adapter.clone(),
        harness.storage.clone(),
    ));
    port.clear_wait_after_second_parent_load
        .store(true, Ordering::SeqCst);
    let tool = SubAgentTool::new(port, harness.adapter.clone());
    let result = invoke_completed(
        &tool,
        json!({"action": "run", "child_session_id": harness.child_session_id}),
        subagent_test_ctx(
            &harness.parent_session_id,
            "cleared-between-snapshot-register",
        ),
    )
    .await
    .expect("already-running run returns after completion");
    let payload: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    assert_eq!(payload["status"], "already_terminal");
    assert_ne!(
        result.display_preference.as_deref(),
        Some("runtime_control:waiting_for_children")
    );
    let parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    assert!(parent
        .agent_runtime_state
        .as_ref()
        .and_then(|runtime| runtime.waiting_for_children.as_ref())
        .is_none());
}

#[tokio::test]
async fn failed_synchronous_launch_rolls_back_only_its_child_wait() {
    for action in ["create", "update", "run", "send_message"] {
        let harness = build_test_harness_with_storage(None, None, true).await;
        harness
            .adapter
            .register_parent_wait_for_child(&harness.parent_session_id, "sibling", None)
            .await
            .expect("seed sibling wait");
        let port = Arc::new(WaitOrderPort::new(
            harness.adapter.clone(),
            harness.storage.clone(),
        ));
        port.fail_launch.store(true, Ordering::SeqCst);
        let tool = SubAgentTool::new(port.clone(), harness.adapter.clone());
        let args = synchronous_launch_args(
            action,
            &harness.child_session_id,
            &harness.workspace_path.to_string_lossy(),
        );
        let error = invoke_completed(
            &tool,
            args,
            subagent_test_ctx(&harness.parent_session_id, action),
        )
        .await
        .expect_err("injected launch failure must fail tool");
        assert!(error.to_string().contains("injected launch failure"));
        assert_eq!(port.checked_launches.load(Ordering::SeqCst), 1);
        assert!(
            harness
                .adapter
                .active_child_ids(&harness.parent_session_id)
                .await
                .is_empty(),
            "{action} failed launch must not be rediscovered by the end-of-turn auto-wait"
        );
        let parent = harness
            .storage
            .load_session(&harness.parent_session_id)
            .await
            .expect("load parent")
            .expect("parent exists");
        let wait = parent
            .agent_runtime_state
            .as_ref()
            .and_then(|state| state.waiting_for_children.as_ref())
            .expect("sibling wait survives rollback");
        assert_eq!(
            wait.child_session_ids,
            ["sibling"],
            "{action} must roll back only its own child wait"
        );
    }
}

#[tokio::test]
async fn cancelled_synchronous_launch_still_compensates_a_rejected_enqueue() {
    for action in ["create", "update", "run"] {
        let harness = build_test_harness_with_storage(None, None, true).await;
        let port = Arc::new(WaitOrderPort::new(
            harness.adapter.clone(),
            harness.storage.clone(),
        ));
        port.hold_first_enqueue.store(true, Ordering::SeqCst);
        let tool = Arc::new(SubAgentTool::new(port.clone(), harness.adapter.clone()));
        let args = synchronous_launch_args(
            action,
            &harness.child_session_id,
            &harness.workspace_path.to_string_lossy(),
        );
        let parent_id = harness.parent_session_id.clone();
        let entered = port.first_enqueue_entered.notified();
        let outer = tokio::spawn(async move {
            invoke_completed(&tool, args, subagent_test_ctx(&parent_id, action)).await
        });
        tokio::time::timeout(Duration::from_secs(5), entered)
            .await
            .expect("launch owner must reach enqueue with durable wait armed");
        outer.abort();
        assert!(outer.await.unwrap_err().is_cancelled());
        port.release_first_enqueue.notify_one();

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let parent = harness
                    .storage
                    .load_session(&harness.parent_session_id)
                    .await
                    .unwrap()
                    .unwrap();
                let wait_cleared = parent
                    .agent_runtime_state
                    .as_ref()
                    .and_then(|state| state.waiting_for_children.as_ref())
                    .is_none();
                let active = harness
                    .adapter
                    .active_child_ids(&harness.parent_session_id)
                    .await;
                if wait_cleared && active.is_empty() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{action} cancellation stranded a pending child or wait"));
        assert_eq!(port.checked_launches.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn cancelled_run_clears_wait_without_releasing_precommit_scheduler_block() {
    let harness = build_test_harness().await;
    let port = Arc::new(WaitOrderPort::new(
        harness.adapter.clone(),
        harness.storage.clone(),
    ));
    port.hold_before_admission.store(true, Ordering::SeqCst);
    let tool = Arc::new(SubAgentTool::new(port.clone(), harness.adapter.clone()));
    let parent_id = harness.parent_session_id.clone();
    let child_id = harness.child_session_id.clone();
    let entered = port.first_enqueue_entered.notified();
    let outer = tokio::spawn(async move {
        invoke_completed(
            &tool,
            json!({"action": "run", "child_session_id": child_id}),
            subagent_test_ctx(&parent_id, "run-precommit-cancel"),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .expect("scheduler must reach a pre-commit block after arming the wait");
    outer.abort();
    assert!(outer.await.unwrap_err().is_cancelled());

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let parent = harness
                .storage
                .load_session(&harness.parent_session_id)
                .await
                .unwrap()
                .unwrap();
            let wait_cleared = parent
                .agent_runtime_state
                .as_ref()
                .and_then(|state| state.waiting_for_children.as_ref())
                .is_none();
            let active = harness
                .adapter
                .active_child_ids(&harness.parent_session_id)
                .await;
            if wait_cleared && active.is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancellation must clear the wait without releasing scheduler");
}

#[tokio::test]
async fn legacy_send_cancellation_clears_wait_while_inbox_is_blocked() {
    assert_chat_cancellation_before_admission(false).await;
}

#[tokio::test]
async fn compact_chat_cancellation_leaves_parent_free_while_inbox_is_blocked() {
    assert_chat_cancellation_before_admission(true).await;
}

async fn assert_chat_cancellation_before_admission(compact: bool) {
    let harness = build_test_harness().await;
    let port = Arc::new(WaitOrderPort::new(
        harness.adapter.clone(),
        harness.storage.clone(),
    ));
    port.hold_message_delivery.store(true, Ordering::SeqCst);
    let tool = Arc::new(SubAgentTool::new(port.clone(), harness.adapter.clone()));
    let parent_id = harness.parent_session_id.clone();
    let child_id = harness.child_session_id.clone();
    let args = if compact {
        json!({"target": child_id, "message": "Do this only if admitted"})
    } else {
        json!({
            "action": "send_message",
            "child_session_id": child_id,
            "message": "Do this only if admitted",
        })
    };
    let entered = port.message_delivery_entered.notified();
    let cancelled = port.message_delivery_cancelled.notified();
    let outer = tokio::spawn(async move {
        invoke_completed(
            &tool,
            args,
            subagent_test_ctx(&parent_id, "send-message-precommit-cancel"),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .expect("delivery must reach the pre-commit Inbox boundary");
    assert_eq!(
        harness
            .parent()
            .await
            .agent_runtime_state
            .and_then(|state| state.waiting_for_children)
            .is_some(),
        !compact,
        "only a legacy send arms a wait before delivery"
    );
    outer.abort();
    assert!(outer.await.unwrap_err().is_cancelled());
    tokio::time::timeout(Duration::from_secs(5), cancelled)
        .await
        .expect("cancellation must drop the blocked admission");

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let parent = harness
                .storage
                .load_session(&harness.parent_session_id)
                .await
                .unwrap()
                .unwrap();
            if parent
                .agent_runtime_state
                .as_ref()
                .and_then(|state| state.waiting_for_children.as_ref())
                .is_none()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the parent must have no wait after cancellation");
    let backlog = harness
        .session_inbox
        .inspect(&harness.child_session_id)
        .await
        .unwrap();
    assert_eq!(backlog.pending + backlog.claimed, 0);
    assert_eq!(backlog.generation, 0);
}

#[tokio::test]
async fn cancelled_background_create_cannot_admit_a_late_child_job() {
    let mut harness = build_test_harness().await;
    let port = Arc::new(WaitOrderPort::new(
        harness.adapter.clone(),
        harness.storage.clone(),
    ));
    port.expect_wait_on_enqueue.store(false, Ordering::SeqCst);
    port.hold_before_admission.store(true, Ordering::SeqCst);
    let tool = Arc::new(SubAgentTool::new(port.clone(), harness.adapter.clone()));
    let parent_id = harness.parent_session_id.clone();
    let workspace = harness.workspace_path.to_string_lossy().to_string();
    let entered = port.first_enqueue_entered.notified();
    let outer = tokio::spawn(async move {
        invoke_completed(
            &tool,
            json!({
                "action": "create",
                "title": "Cancelled background child",
                "responsibility": "Return immediately",
                "prompt": "Return immediately",
                "workspace": workspace,
                "wait": false,
            }),
            subagent_test_ctx(&parent_id, "cancelled-background-create"),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .expect("prepared child must reach the scheduler admission boundary");
    let child_id = port.last_admit_child_id.read().unwrap().clone().unwrap();
    outer.abort();
    assert!(outer.await.unwrap_err().is_cancelled());
    port.release_first_enqueue.notify_one();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let child = harness
                .storage
                .load_session(&child_id)
                .await
                .unwrap()
                .unwrap();
            if child.last_run_status().as_deref() == Some("error") {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancelled background child must become terminal");
    assert!(harness
        .adapter
        .active_child_ids(&harness.parent_session_id)
        .await
        .is_empty());
    let parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    assert!(parent
        .agent_runtime_state
        .as_ref()
        .and_then(|state| state.waiting_for_children.as_ref())
        .is_none());
    while let Ok(event) = harness.parent_rx.try_recv() {
        assert!(
            !matches!(
                event,
                AgentEvent::SubAgentStarted { child_session_id, .. }
                    if child_session_id == child_id
            ),
            "a cancelled pre-admission child must not publish SubAgentStarted"
        );
    }
}

#[tokio::test]
async fn cancelled_before_delivery_rolls_back_wait_without_sending() {
    for action in ["create", "update", "run", "send_message"] {
        let harness = build_test_harness_with_storage(None, None, true).await;
        let port = Arc::new(WaitOrderPort::new(
            harness.adapter.clone(),
            harness.storage.clone(),
        ));
        port.hold_wait_after_persist.store(true, Ordering::SeqCst);
        let tool = Arc::new(SubAgentTool::new(port.clone(), harness.adapter.clone()));
        let args = synchronous_launch_args(
            action,
            &harness.child_session_id,
            &harness.workspace_path.to_string_lossy(),
        );
        let parent_id = harness.parent_session_id.clone();
        let wait_persisted = port.wait_persisted.notified();
        let mut outer = tokio::spawn(async move {
            invoke_completed(&tool, args, subagent_test_ctx(&parent_id, action)).await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                _ = wait_persisted => {}
                outcome = &mut outer => panic!("{action} ended before persisting its parent wait: {outcome:?}"),
            }
        })
            .await
            .unwrap_or_else(|_| panic!("{action} parent wait must be persisted before cancellation"));
        outer.abort();
        assert!(outer.await.unwrap_err().is_cancelled());
        port.release_wait.notify_one();

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let parent = harness
                    .storage
                    .load_session(&harness.parent_session_id)
                    .await
                    .unwrap()
                    .unwrap();
                let wait_cleared = parent
                    .agent_runtime_state
                    .as_ref()
                    .and_then(|state| state.waiting_for_children.as_ref())
                    .is_none();
                if wait_cleared {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{action} cancellation did not clear its durable wait"));
        assert_eq!(port.checked_launches.load(Ordering::SeqCst), 0);
        assert!(harness
            .adapter
            .active_child_ids(&harness.parent_session_id)
            .await
            .is_empty());
        if action != "send_message" {
            let child_id = port.last_wait_child_id.read().unwrap().clone().unwrap();
            let child = harness
                .storage
                .load_session(&child_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                child.last_run_status().as_deref(),
                Some("error"),
                "{action} left its prepared child non-terminal"
            );
        }
        let child_backlog = harness
            .session_inbox
            .inspect(&harness.child_session_id)
            .await
            .unwrap();
        assert_eq!(child_backlog.generation, 0, "{action} delivered a message");
        let parent_backlog = harness
            .session_inbox
            .inspect(&harness.parent_session_id)
            .await
            .unwrap();
        assert_eq!(parent_backlog.generation, 0, "{action} enqueued a child");
    }
}

#[tokio::test]
async fn failed_parent_wait_acknowledgement_marks_prepared_child_terminal() {
    let harness = build_test_harness().await;
    let port = Arc::new(WaitOrderPort::new(
        harness.adapter.clone(),
        harness.storage.clone(),
    ));
    port.fail_wait_after_persist.store(true, Ordering::SeqCst);
    let tool = SubAgentTool::new(port.clone(), harness.adapter.clone());
    let error = invoke_completed(
        &tool,
        synchronous_launch_args(
            "create",
            &harness.child_session_id,
            &harness.workspace_path.to_string_lossy(),
        ),
        subagent_test_ctx(&harness.parent_session_id, "failed-wait-ack"),
    )
    .await
    .expect_err("uncertain wait acknowledgement must not launch child");
    assert!(error
        .to_string()
        .contains("injected parent wait acknowledgement failure"));
    assert_eq!(port.checked_launches.load(Ordering::SeqCst), 0);
    assert!(harness
        .adapter
        .active_child_ids(&harness.parent_session_id)
        .await
        .is_empty());
    let child_id = port.last_wait_child_id.read().unwrap().clone().unwrap();
    let child = harness
        .storage
        .load_session(&child_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(child.last_run_status().as_deref(), Some("error"));
    let parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    assert!(parent
        .agent_runtime_state
        .as_ref()
        .and_then(|state| state.waiting_for_children.as_ref())
        .is_none());
}

#[tokio::test]
async fn cancelled_send_message_finishes_activation_failure_after_inbox_admission() {
    let harness = build_test_harness().await;
    harness.activation.pause_next.store(true, Ordering::SeqCst);
    harness.activation.fail_next();
    let tool = Arc::new(SubAgentTool::new(
        harness.adapter.clone(),
        harness.adapter.clone(),
    ));
    let parent_id = harness.parent_session_id.clone();
    let child_id = harness.child_session_id.clone();
    let entered = harness.activation.activation_entered.notified();
    let outer = tokio::spawn(async move {
        invoke_completed(
            &tool,
            json!({
                "action": "send_message",
                "child_session_id": child_id,
                "message": "retry after the activation failure"
            }),
            subagent_test_ctx(&parent_id, "cancelled-send-message"),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .expect("message must reach activation after durable inbox admission");
    let admitted = harness
        .session_inbox
        .inspect(&harness.child_session_id)
        .await
        .unwrap();
    assert_eq!(admitted.generation, 1);
    outer.abort();
    assert!(outer.await.unwrap_err().is_cancelled());
    harness.activation.release_activation.notify_one();

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let parent = harness
                .storage
                .load_session(&harness.parent_session_id)
                .await
                .unwrap()
                .unwrap();
            if parent
                .agent_runtime_state
                .as_ref()
                .and_then(|state| state.waiting_for_children.as_ref())
                .is_none()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("activation failure after caller cancellation must clear unsatisfiable wait");
    let backlog = harness
        .session_inbox
        .inspect(&harness.child_session_id)
        .await
        .unwrap();
    assert_eq!(backlog.generation, 1);
    assert_eq!(backlog.pending + backlog.claimed, 1);
}

// -----------------------------------------------------------------------
// ④ Batched parent-wait registration
// -----------------------------------------------------------------------

#[tokio::test]
async fn child_workspace_selection_uses_durable_metadata_and_current_project_default() {
    use bamboo_engine::project_context::{WorkspaceSource, WORKSPACE_SOURCE_METADATA_KEY};
    let harness = build_test_harness().await;
    let mut parent = harness
        .adapter
        .load_root_session(&harness.parent_session_id)
        .await
        .unwrap();
    let selected = tempfile::tempdir().unwrap();
    let selected_path = selected
        .path()
        .canonicalize()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    parent.workspace = Some(harness.workspace_path.to_string_lossy().into_owned());
    parent.set_workspace_path_meta(&selected_path);
    // A prior publication cache and legacy field cannot beat durable metadata.
    bamboo_agent_core::workspace_state::publish_resolved_workspace(
        &parent.id,
        harness.workspace_path.clone(),
    );
    let (path, source) = harness
        .adapter
        .resolve_child_workspace(&parent, None)
        .await
        .unwrap();
    assert_eq!(path, selected_path);
    assert_eq!(source, WorkspaceSource::Session);
    let (path, source) = harness
        .adapter
        .resolve_child_workspace(&parent, Some(harness.workspace_path.to_str().unwrap()))
        .await
        .unwrap();
    assert_eq!(path, harness.workspace_path.to_string_lossy());
    assert_eq!(source, WorkspaceSource::Explicit);
    parent.metadata.remove("workspace_path");
    parent.runtime_metadata.as_mut().unwrap().workspace_path = None;
    let (path, source) = harness
        .adapter
        .resolve_child_workspace(&parent, None)
        .await
        .unwrap();
    assert_eq!(path, harness.workspace_path.to_string_lossy());
    assert_eq!(source, WorkspaceSource::Session);

    let project = harness
        .project_store
        .create_with_project_path("Plan Project", None, selected_path.as_str(), Vec::new())
        .unwrap();
    parent.set_project_id_meta(project.id.to_string());
    parent.set_workspace_path_meta(&selected_path);
    parent.metadata.insert(
        WORKSPACE_SOURCE_METADATA_KEY.into(),
        "project_default".into(),
    );
    let moved = tempfile::tempdir().unwrap();
    let project = harness
        .project_store
        .update_with_project_path(
            &project.id,
            project.revision,
            moved.path().to_str().unwrap(),
            |_| Ok(()),
        )
        .unwrap();
    let (path, source) = harness
        .adapter
        .resolve_child_workspace(&parent, None)
        .await
        .unwrap();
    assert_eq!(Some(path.as_str()), project.project_path.as_deref());
    assert_eq!(source, WorkspaceSource::ProjectDefault);
    // Assigned parents without durable metadata also use the current Project,
    // even if an older legacy workspace field remains populated.
    parent.metadata.remove("workspace_path");
    parent.metadata.remove(WORKSPACE_SOURCE_METADATA_KEY);
    parent.runtime_metadata.as_mut().unwrap().workspace_path = None;
    let (path, source) = harness
        .adapter
        .resolve_child_workspace(&parent, None)
        .await
        .unwrap();
    assert_eq!(Some(path.as_str()), project.project_path.as_deref());
    assert_eq!(source, WorkspaceSource::ProjectDefault);
}

#[tokio::test]
async fn child_workspace_rejects_missing_invalid_and_foreign_paths() {
    let harness = build_test_harness_with_storage(None, None, false).await;
    let mut parent = harness
        .adapter
        .load_root_session(&harness.parent_session_id)
        .await
        .unwrap();
    parent.workspace = None;
    // Deliberately leave a cached fallback present: it supplies no authority.
    bamboo_agent_core::workspace_state::publish_resolved_workspace(
        &parent.id,
        harness.workspace_path.clone(),
    );
    let storage_dir = harness.workspace_path.parent().unwrap().join("storage");
    let before = std::fs::read_dir(&storage_dir).unwrap().count();
    let invalid = tempfile::NamedTempFile::new().unwrap();
    let foreign = tempfile::tempdir().unwrap();
    harness
        .project_store
        .create_with_project_path(
            "Foreign Child Project",
            None,
            foreign.path().to_string_lossy(),
            Vec::new(),
        )
        .unwrap();
    for workspace in [None, Some(invalid.path()), Some(foreign.path())] {
        if let Some(path) = workspace {
            parent.set_workspace_path_meta(path.to_string_lossy());
        } else {
            parent.metadata.remove("workspace_path");
            if let Some(metadata) = parent.runtime_metadata.as_mut() {
                metadata.workspace_path = None;
            }
        }
        harness.storage.save_session(&parent).await.unwrap();
        let error = harness
            .adapter
            .resolve_child_workspace(&parent, None)
            .await
            .unwrap_err();
        assert!(
            matches!(error, ChildSessionError::InvalidArguments(_)),
            "{error:?}"
        );
        assert_eq!(
            std::fs::read_dir(&storage_dir).unwrap().count(),
            before,
            "invalid default must not persist a Child"
        );
        assert!(!harness
            .storage
            .load_session(&parent.id)
            .await
            .unwrap()
            .unwrap()
            .agent_runtime_state
            .as_ref()
            .is_some_and(|runtime| runtime.waiting_for_children.is_some()));
    }
    // Explicit override remains subject to the same foreign ownership check.
    let error = harness
        .adapter
        .resolve_child_workspace(&parent, foreign.path().to_str())
        .await
        .unwrap_err();
    assert!(matches!(error, ChildSessionError::InvalidArguments(_)));
    assert_eq!(std::fs::read_dir(&storage_dir).unwrap().count(), before);

    // An assigned legacy path is not a canonical Project selection. Neither
    // a relative cwd nor an older valid path repairs an unconfigured Project.
    let unconfigured = harness
        .project_store
        .create("Unconfigured Child Project", None)
        .unwrap();
    parent.set_project_id_meta(unconfigured.id.to_string());
    parent.metadata.remove("workspace_path");
    parent.runtime_metadata.as_mut().unwrap().workspace_path = None;
    for legacy in [".", harness.workspace_path.to_str().unwrap()] {
        parent.workspace = Some(legacy.into());
        harness.storage.save_session(&parent).await.unwrap();
        let error = harness
            .adapter
            .resolve_child_workspace(&parent, None)
            .await
            .unwrap_err();
        assert!(
            matches!(error, ChildSessionError::InvalidArguments(_)),
            "{error:?}"
        );
        assert!(error.to_string().contains("project_path"), "{error}");
        assert_eq!(std::fs::read_dir(&storage_dir).unwrap().count(), before);
    }
}

#[tokio::test]
async fn child_publication_uses_the_validating_instance_workspace_root() {
    let instance_root = tempfile::tempdir().expect("instance workspace root");
    let canonical_instance_root = instance_root
        .path()
        .canonicalize()
        .expect("canonical instance workspace root");
    let foreign_workspace = tempfile::tempdir().expect("foreign workspace");
    let resolver = bamboo_agent_core::workspace_state::WorkspaceResolver::new(|| None, {
        let root = instance_root.path().to_path_buf();
        move || bamboo_agent_core::workspace_state::WorkspaceRootConfig {
            root: root.clone(),
            confine: true,
        }
    });
    let harness = build_test_harness_with_options(None, Some(resolver)).await;
    let parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .expect("load parent")
        .expect("parent");
    let child_id = "instance-confined-child".to_string();

    child_session::create_child_action(
        harness.adapter.as_ref(),
        child_session::CreateChildInput {
            parent_session: parent,
            child_id: child_id.clone(),
            title: "Confined child".to_string(),
            responsibility: "Inspect".to_string(),
            assignment_prompt: "Inspect".to_string(),
            subagent_type: "workspace-probe".to_string(),
            workspace: foreign_workspace.path().to_string_lossy().into_owned(),
            workspace_source: bamboo_engine::project_context::WorkspaceSource::Explicit,
            model_override: None,
            model_ref_override: None,
            runtime_metadata: HashMap::new(),
            read_only: false,
            auto_run: false,
            reasoning_effort: None,
            lifecycle: None,
            resident_name: None,
            resident_context: None,
            disabled_tools: None,
            context_fork: None,
        },
    )
    .await
    .expect("instance-confined child");

    let published =
        bamboo_agent_core::workspace_state::get_workspace(&child_id).expect("published workspace");
    assert!(published.starts_with(&canonical_instance_root));
    assert!(
        published.is_dir(),
        "the same instance resolver that validated the relocated target must materialize it"
    );
}

#[tokio::test]
async fn supervisor_common_child_constructor_keeps_ordinary_identity_for_all_role_labels() {
    let harness = build_test_harness_with_storage(None, None, true).await;
    let store = &harness.adapter.session_store;
    let receipt = store
        .get_or_create_default_supervisor("test-model")
        .await
        .unwrap();
    let root = store
        .load_session(&receipt.session_id)
        .await
        .unwrap()
        .unwrap();
    let mut nested_parent: Option<Session> = None;
    // This matrix exercises common child construction, including cosmetic role
    // labels; it does not invoke the separate GuardianSpawner entry point.
    for (role, lifecycle, name) in [
        ("worker", None, None),
        ("resident", Some("resident"), Some("authority-resident")),
        ("guardian", None, None),
        ("nested", None, None),
    ] {
        let parent = if role == "nested" {
            nested_parent.clone().unwrap()
        } else {
            root.clone()
        };
        let child_id = format!("ordinary-{role}-{}", Uuid::new_v4());
        child_session::create_child_action(
            harness.adapter.as_ref(),
            child_session::CreateChildInput {
                parent_session: parent,
                child_id: child_id.clone(),
                title: role.into(),
                responsibility: "Inspect".into(),
                assignment_prompt: "Inspect".into(),
                subagent_type: role.into(),
                workspace: harness.workspace_path.to_string_lossy().into_owned(),
                workspace_source: bamboo_engine::project_context::WorkspaceSource::Explicit,
                model_override: None,
                model_ref_override: None,
                runtime_metadata: HashMap::from([
                    ("authority_identity".into(), "supervisor".into()),
                    ("role".into(), "supervisor".into()),
                ]),
                read_only: false,
                auto_run: false,
                reasoning_effort: None,
                lifecycle: lifecycle.map(str::to_string),
                resident_name: name.map(str::to_string),
                resident_context: None,
                disabled_tools: None,
                context_fork: None,
            },
        )
        .await
        .unwrap();
        let child = harness
            .storage
            .load_session(&child_id)
            .await
            .unwrap()
            .unwrap();
        assert!(child.authority_identity.is_ordinary(), "{role}");
        assert_eq!(child.root_session_id, receipt.session_id);
        assert_eq!(child.project_id_meta(), root.project_id_meta());
        if role == "worker" {
            nested_parent = Some(child);
        }
    }
    assert_eq!(
        store
            .load_root_authority(&receipt.session_id)
            .await
            .unwrap()
            .unwrap()
            .authority_identity,
        root.authority_identity
    );
}

#[tokio::test]
async fn child_resident_and_guardian_reject_cross_project_workspace_without_side_effects() {
    let harness = build_test_harness().await;
    let workspace = tempfile::tempdir().expect("workspace");
    let parent_project = harness
        .project_store
        .create("Parent Project", None)
        .expect("Parent Project");
    let _workspace_owner = harness
        .project_store
        .create_with_bindings(
            "Workspace Owner",
            None,
            vec![bamboo_domain::WorkspaceBinding {
                path: workspace.path().to_string_lossy().into_owned(),
                label: None,
                git_common_dir: None,
            }],
        )
        .expect("Workspace Owner");
    let mut parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .expect("load parent")
        .expect("parent");
    parent.set_project_id_meta(parent_project.id.to_string());
    harness
        .storage
        .save_session(&parent)
        .await
        .expect("save parent");

    for (role, lifecycle, resident_name) in [
        ("workspace-probe", None, None),
        ("resident", Some("resident"), Some("stable")),
        ("guardian", None, None),
    ] {
        let child_id = format!("cross-project-{role}");
        let error = child_session::create_child_action(
            harness.adapter.as_ref(),
            child_session::CreateChildInput {
                parent_session: parent.clone(),
                child_id: child_id.clone(),
                title: format!("{role} child"),
                responsibility: "Inspect".to_string(),
                assignment_prompt: "Inspect".to_string(),
                subagent_type: role.to_string(),
                workspace: workspace.path().to_string_lossy().into_owned(),
                workspace_source: bamboo_engine::project_context::WorkspaceSource::Explicit,
                model_override: None,
                model_ref_override: None,
                runtime_metadata: HashMap::new(),
                read_only: false,
                auto_run: false,
                reasoning_effort: None,
                lifecycle: lifecycle.map(str::to_string),
                resident_name: resident_name.map(str::to_string),
                resident_context: None,
                disabled_tools: None,
                context_fork: None,
            },
        )
        .await
        .expect_err("cross-Project child workspace must fail closed");
        assert!(error.to_string().contains("belongs to Project"));
        assert!(
            harness
                .storage
                .load_session(&child_id)
                .await
                .expect("load child")
                .is_none(),
            "{role} conflict must not persist a child"
        );
        assert!(
            harness
                .adapter
                .session_store
                .get_index_entry(&child_id)
                .await
                .is_none(),
            "{role} conflict must not index a child"
        );
        assert!(
            bamboo_agent_core::workspace_state::get_workspace(&child_id).is_none(),
            "{role} conflict must not mutate runtime workspace state"
        );
    }
}

#[tokio::test]
async fn unassigned_child_rejects_stale_bound_workspace_without_persistence() {
    let harness = build_test_harness().await;
    let stale_workspace = tempfile::tempdir().expect("stale workspace");
    let stale_path = stale_workspace.path().to_path_buf();
    harness
        .project_store
        .create_with_bindings(
            "Former Workspace Owner",
            None,
            vec![bamboo_domain::WorkspaceBinding {
                path: stale_path.to_string_lossy().into_owned(),
                label: None,
                git_common_dir: None,
            }],
        )
        .expect("bind workspace while it exists");
    stale_workspace.close().expect("remove bound workspace");
    assert!(!stale_path.exists());

    let index_before = harness
        .adapter
        .session_store
        .list_index_entries()
        .await
        .into_iter()
        .map(|entry| entry.id)
        .collect::<Vec<_>>();
    let cache_len_before = harness.adapter.sessions_cache.len();
    let runners_before = harness.agent_runners.read().await.len();
    let parent_before = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .expect("load parent")
        .expect("parent");

    let error = invoke_completed(
        &harness.tool,
        json!({
            "action": "create",
            "title": "Must not be created",
            "responsibility": "Inspect",
            "prompt": "Inspect the stale workspace.",
            "workspace": stale_path,
            "auto_run": false
        }),
        ctx_for(&harness.parent_session_id, "stale-workspace").to_tool_ctx(),
    )
    .await
    .expect_err("server adapter must always use authoritative workspace validation");
    assert!(
        matches!(error, ToolError::InvalidArguments(ref message) if message.contains("does not exist"))
    );

    assert_eq!(
        harness
            .adapter
            .session_store
            .list_index_entries()
            .await
            .into_iter()
            .map(|entry| entry.id)
            .collect::<Vec<_>>(),
        index_before,
        "rejected child must not be indexed"
    );
    assert_eq!(harness.adapter.sessions_cache.len(), cache_len_before);
    assert_eq!(harness.agent_runners.read().await.len(), runners_before);
    let parent_after = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .expect("reload parent")
        .expect("parent");
    assert_eq!(
        serde_json::to_value(parent_after).expect("parent after JSON"),
        serde_json::to_value(parent_before).expect("parent before JSON"),
        "rejected child must not mutate or persist its parent"
    );
}

#[tokio::test]
async fn concurrent_parent_wait_registrations_all_land_in_wait_set() {
    let harness = build_test_harness().await;
    let adapter = harness.adapter.clone();
    let parent_id = harness.parent_session_id.clone();

    // Fire several registrations for the same parent concurrently, exactly as
    // a round of parallel `SubAgent.create` calls would.
    let child_ids: Vec<String> = (0..6).map(|i| format!("c-{i}")).collect();
    let mut handles = Vec::new();
    for id in &child_ids {
        let adapter = adapter.clone();
        let parent_id = parent_id.clone();
        let id = id.clone();
        handles.push(tokio::spawn(async move {
            adapter
                .register_parent_wait_for_child(&parent_id, &id, Some("tc-1"))
                .await
        }));
    }
    for h in handles {
        h.await.unwrap().expect("registration should succeed");
    }

    // Every child must be durably present in the parent's wait set, with no
    // duplicates — regardless of how the concurrent calls coalesced.
    let parent = harness
        .storage
        .load_session(&parent_id)
        .await
        .unwrap()
        .unwrap();
    let wait = parent
        .agent_runtime_state
        .expect("runtime state persisted")
        .waiting_for_children
        .expect("wait state persisted");
    let mut got = wait.child_session_ids.clone();
    got.sort();
    assert_eq!(
        got, child_ids,
        "all children must be registered exactly once"
    );
    assert_eq!(
        parent
            .metadata
            .get("runtime.suspend_reason")
            .map(String::as_str),
        Some("waiting_for_children")
    );
}

#[tokio::test]
async fn repeated_registration_of_same_child_is_idempotent() {
    let harness = build_test_harness().await;
    let adapter = harness.adapter.clone();
    let parent_id = harness.parent_session_id.clone();

    for _ in 0..3 {
        adapter
            .register_parent_wait_for_child(&parent_id, "dup-child", None)
            .await
            .unwrap();
    }

    let parent = harness
        .storage
        .load_session(&parent_id)
        .await
        .unwrap()
        .unwrap();
    let wait = parent
        .agent_runtime_state
        .unwrap()
        .waiting_for_children
        .unwrap();
    assert_eq!(wait.child_session_ids, vec!["dup-child".to_string()]);
}

#[tokio::test]
async fn failed_launch_rollback_removes_only_its_child_from_the_parent_wait() {
    let harness = build_test_harness().await;
    let adapter = harness.adapter.clone();
    let parent_id = harness.parent_session_id.clone();

    adapter
        .register_parent_wait_for_child(&parent_id, "failed-child", Some("tc-failed"))
        .await
        .unwrap();
    adapter
        .register_parent_wait_for_child(&parent_id, "live-sibling", Some("tc-live"))
        .await
        .unwrap();

    adapter
        .rollback_parent_wait_for_child(&parent_id, "failed-child")
        .await
        .expect("rollback should preserve the live sibling");

    let parent = harness
        .storage
        .load_session(&parent_id)
        .await
        .unwrap()
        .unwrap();
    let wait = parent
        .agent_runtime_state
        .expect("runtime state")
        .waiting_for_children
        .expect("sibling wait must remain armed");
    assert_eq!(wait.child_session_ids, vec!["live-sibling".to_string()]);
    assert_eq!(
        parent
            .metadata
            .get("runtime.suspend_reason")
            .map(String::as_str),
        Some("waiting_for_children")
    );

    adapter
        .rollback_parent_wait_for_child(&parent_id, "live-sibling")
        .await
        .expect("last-child rollback should clear the wait");
    let parent = harness
        .storage
        .load_session(&parent_id)
        .await
        .unwrap()
        .unwrap();
    assert!(parent
        .agent_runtime_state
        .and_then(|state| state.waiting_for_children)
        .is_none());
    assert!(!parent.metadata.contains_key("runtime.suspend_reason"));
}

#[tokio::test]
async fn parent_wait_slot_is_evicted_after_flush_drains() {
    // Issue #346: the per-parent coalescing slot must not linger in
    // `parent_wait_slots` after its pending queue drains, otherwise the map
    // grows by one entry per parent-that-ever-spawned and never shrinks.
    let harness = build_test_harness().await;
    let adapter = harness.adapter.clone();
    let parent_id = harness.parent_session_id.clone();

    adapter
        .register_parent_wait_for_child(&parent_id, "one-child", None)
        .await
        .unwrap();

    assert!(
        adapter.parent_wait_slots.is_empty(),
        "coalescing slot must be evicted once the batch is persisted and pending drains"
    );
}

#[tokio::test]
async fn parent_wait_slots_drain_after_concurrent_registrations() {
    let harness = build_test_harness().await;
    let adapter = harness.adapter.clone();
    let parent_id = harness.parent_session_id.clone();

    let mut handles = Vec::new();
    for i in 0..6 {
        let adapter = adapter.clone();
        let parent_id = parent_id.clone();
        handles.push(tokio::spawn(async move {
            adapter
                .register_parent_wait_for_child(&parent_id, &format!("c-{i}"), None)
                .await
        }));
    }
    for h in handles {
        h.await.unwrap().unwrap();
    }

    assert!(
        adapter.parent_wait_slots.is_empty(),
        "no coalescing slot should linger once all concurrent registrations drain"
    );
}

// -----------------------------------------------------------------------
// Decoupled create + explicit SubAgent.wait
// -----------------------------------------------------------------------

fn ctx_for<'a>(session_id: &'a str, tool_call_id: &'static str) -> ToolExecutionContext<'a> {
    ToolExecutionContext {
        executing_supervisor: None,
        session_id: Some(session_id),
        root_session_id: None,
        tool_call_id,
        event_tx: None,
        available_tool_schemas: None,
        bypass_permissions: false,
        auto_approve_permissions: false,
        plan_read_only: false,
        can_async_resume: false,
        bash_completion_sink: None,
        pre_parsed_args: None,
    }
}

#[tokio::test]
async fn create_without_subagent_type_defaults_to_worker_label() {
    let harness = build_test_harness().await;
    let result = invoke_completed(
        &harness.tool,
        json!({
            "action": "create",
            "title": "No Label Child",
            "responsibility": "Do work",
            "prompt": "Do the work",
            "workspace": harness.workspace_path.to_string_lossy()
            // subagent_type intentionally omitted
        }),
        ctx_for(&harness.parent_session_id, "tc_no_label").to_tool_ctx(),
    )
    .await
    .expect("create must succeed without subagent_type");

    let payload: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    assert_eq!(payload["subagent_type"].as_str(), Some("worker"));
}

#[tokio::test]
async fn create_refused_at_max_spawn_depth() {
    // Phase 6: an agent at the depth cap cannot create more sub-agents (bounds
    // worker→worker→… recursion). Use a real nested Child at the cap.
    let harness = build_test_harness_with_storage(None, None, true).await;
    let parent =
        nested_parent_at_depth(&harness, bamboo_server_tools::DEFAULT_MAX_SPAWN_DEPTH).await;

    let err = invoke_completed(
        &harness.tool,
            json!({"action":"create","title":"X","responsibility":"Y","prompt":"Z","workspace":harness.workspace_path.to_string_lossy()}),
            ctx_for(&parent.id, "tc_depth_cap").to_tool_ctx(),
        )
        .await
        .expect_err("create at the depth cap must be refused");
    assert!(
        matches!(err, bamboo_agent_core::tools::ToolError::InvalidArguments(ref m) if m.contains("depth limit")),
        "expected a depth-limit InvalidArguments, got {err:?}"
    );
}

#[tokio::test]
async fn create_allowed_just_below_max_spawn_depth() {
    // One level below the cap, create proceeds (depth gate does not fire).
    let harness = build_test_harness_with_storage(None, None, true).await;
    let parent =
        nested_parent_at_depth(&harness, bamboo_server_tools::DEFAULT_MAX_SPAWN_DEPTH - 1).await;

    let result = invoke_completed(
        &harness.tool,
            json!({"action":"create","title":"X","responsibility":"Y","prompt":"Z","workspace":harness.workspace_path.to_string_lossy()}),
            ctx_for(&parent.id, "tc_depth_ok").to_tool_ctx(),
        )
        .await;
    assert!(
        result.is_ok(),
        "create just below the cap should proceed, got {result:?}"
    );
}

async fn nested_parent_at_depth(harness: &TestHarness, depth: u32) -> Session {
    let mut parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    for level in 1..=depth {
        let child = Session::new_child_of(
            format!("depth-{level}"),
            &parent,
            "gpt-5",
            format!("Depth {level}"),
        );
        harness.storage.save_session(&child).await.unwrap();
        parent = child;
    }
    parent
}

fn spawn_depth_input(
    harness: &TestHarness,
    parent: Session,
    child_id: &str,
) -> child_session::CreateChildInput {
    child_session::CreateChildInput {
        parent_session: parent,
        child_id: child_id.into(),
        title: "Depth policy child".into(),
        responsibility: "Inspect".into(),
        assignment_prompt: "Inspect the assigned scope".into(),
        subagent_type: "worker".into(),
        workspace: harness.workspace_path.to_string_lossy().into_owned(),
        workspace_source: bamboo_engine::project_context::WorkspaceSource::Explicit,
        model_override: None,
        model_ref_override: None,
        runtime_metadata: HashMap::new(),
        read_only: false,
        auto_run: false,
        reasoning_effort: None,
        lifecycle: None,
        resident_name: None,
        resident_context: None,
        disabled_tools: None,
        context_fork: None,
    }
}

#[tokio::test]
async fn new_subagent_starts_with_its_own_empty_task_plan() {
    let harness = build_test_harness_with_storage(None, None, true).await;
    let mut parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    parent.task_list = Some(
        bamboo_tools::TaskTool::task_list_from_args(
            &json!({"tasks":[{"content":"Root work", "status":"pending"}]}),
            &parent.id,
        )
        .unwrap(),
    );
    parent.set_task_list_version_meta("7");
    harness.storage.save_session(&parent).await.unwrap();

    let created = child_session::create_child_action(
        harness.adapter.as_ref(),
        spawn_depth_input(&harness, parent, "child-local-task-plan"),
    )
    .await
    .unwrap();
    let child = harness
        .storage
        .load_session(&created.child_session_id)
        .await
        .unwrap()
        .unwrap();
    assert!(child.task_list.is_none());
    assert!(child.task_list_version_meta().is_none());
}

#[tokio::test]
async fn spawn_depth_zero_rejects_legacy_compact_and_direct_creation_before_effects() {
    let h = build_test_harness_with_storage(None, None, true).await;
    h.adapter
        .config
        .write()
        .await
        .subagents_mut()
        .max_spawn_depth = Some(0);
    let parent = h
        .storage
        .load_session(&h.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    let before = h.adapter.session_store.list_index_entries().await.len();
    for (index, args) in [
        json!({"action":"create","title":"Child","responsibility":"Inspect","prompt":"Inspect","workspace":h.workspace_path,"auto_run":false}),
        json!({"message":"Inspect the assigned scope"}),
    ].into_iter().enumerate() {
        let error = invoke_completed(
            &h.tool,
            args,
            ctx_for(&parent.id, "depth-zero").to_tool_ctx(),
        )
        .await
        .unwrap_err();
        // Both the legacy and the compact create must report the depth cap
        // itself: it is a bounded, executable diagnostic, so the compact
        // facade forwards it instead of the generic chat guidance (#3884).
        assert!(
            error.to_string().contains("depth limit (0)"),
            "index={index}: {error}"
        );
    }
    let error = child_session::create_child_action(
        h.adapter.as_ref(),
        spawn_depth_input(&h, parent, "depth-zero-direct"),
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("depth limit (0)"));
    assert_eq!(
        h.adapter.session_store.list_index_entries().await.len(),
        before
    );
    assert_eq!(h.activation.calls.load(Ordering::SeqCst), 0);
    assert!(h.agent_runners.read().await.is_empty());
    assert!(bamboo_agent_core::workspace_state::get_workspace("depth-zero-direct").is_none());
}

/// A *legal* compact create whose parent workspace is unusable must name the
/// workspace, create nothing, and — because it never ran the tool — not be
/// charged to the run-scoped delegation circuit (#3884).
#[tokio::test]
async fn compact_create_with_unusable_parent_workspace_reports_it_without_side_effects() {
    let h = build_test_harness_with_storage(None, None, true).await;
    let mut parent = h
        .storage
        .load_session(&h.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    let before = h.adapter.session_store.list_index_entries().await.len();

    let file = tempfile::NamedTempFile::new().unwrap();
    let cases = [
        // A directory the parent points at but that does not exist.
        h.workspace_path.join("missing-parent-workspace"),
        // A path that exists but is a file, not a directory.
        file.path().to_path_buf(),
    ];
    for (index, selected) in cases.into_iter().enumerate() {
        parent.set_workspace_path_meta(selected.to_string_lossy());
        h.storage.save_session(&parent).await.unwrap();

        let error = invoke_completed(
            &h.tool,
            json!({"message": "Inspect the assigned scope"}),
            ctx_for(&parent.id, "unusable-workspace").to_tool_ctx(),
        )
        .await
        .unwrap_err();

        // The reason must be the workspace, not generic shape guidance and not a
        // cursor instruction the caller could never satisfy.
        let message = error.to_string();
        assert!(
            message.contains("shared_parent_workspace_unavailable"),
            "index={index}: {message}"
        );
        assert!(
            !message.contains("inspection cursor"),
            "index={index}: {message}"
        );
        // Nothing may be created or activated on a rejected create.
        assert_eq!(
            h.adapter.session_store.list_index_entries().await.len(),
            before,
            "index={index}"
        );
        assert_eq!(
            h.activation.calls.load(Ordering::SeqCst),
            0,
            "index={index}"
        );
        assert!(h.agent_runners.read().await.is_empty(), "index={index}");
    }
}

#[tokio::test]
async fn spawn_depth_reload_changes_later_creation_without_rewriting_lineage() {
    let h = build_test_harness_with_storage(None, None, true).await;
    let parent = nested_parent_at_depth(&h, 1).await;
    h.adapter
        .config
        .write()
        .await
        .subagents_mut()
        .max_spawn_depth = Some(2);
    let first = child_session::create_child_action(
        h.adapter.as_ref(),
        spawn_depth_input(&h, parent.clone(), "depth-two-child"),
    )
    .await
    .unwrap();
    let child = h
        .storage
        .load_session(&first.child_session_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(child.spawn_depth, 2);
    assert_eq!(child.parent_session_id.as_deref(), Some(parent.id.as_str()));
    assert_eq!(child.root_session_id, h.parent_session_id);
    let saved = serde_json::to_value(&child).unwrap();
    let before = h.adapter.session_store.list_index_entries().await.len();

    h.adapter
        .config
        .write()
        .await
        .subagents_mut()
        .max_spawn_depth = Some(1);
    for (index, args) in [
        json!({"action":"create","title":"Child","responsibility":"Inspect","prompt":"Inspect","workspace":h.workspace_path,"auto_run":false}),
        json!({"intent":"chat","message":"Inspect the assigned scope"}),
    ].into_iter().enumerate() {
        let error = invoke_completed(
            &h.tool,
            args,
            ctx_for(&child.id, "depth-lowered").to_tool_ctx(),
        )
        .await
        .unwrap_err();
        // Both forms must surface the depth cap: it is bounded and actionable,
        // so the compact facade no longer replaces it with generic guidance.
        assert!(
            error.to_string().contains("depth limit (1)"),
            "index={index}: {error}"
        );
    }
    assert_eq!(
        h.adapter.session_store.list_index_entries().await.len(),
        before
    );
    assert_eq!(
        serde_json::to_value(h.storage.load_session(&child.id).await.unwrap().unwrap()).unwrap(),
        saved
    );
    // A lower creation cap cannot invalidate the existing child's visibility.
    child_session::owned_tree::inspect_owned_tree(
        h.adapter.session_store.as_ref(),
        &child.id,
        None,
    )
    .await
    .unwrap();

    h.adapter
        .config
        .write()
        .await
        .subagents_mut()
        .max_spawn_depth = Some(3);
    // The same valid compact create rejected above now succeeds after reload.
    let second = invoke_completed(
        &h.tool,
        json!({"intent":"chat","message":"Inspect the assigned scope"}),
        ctx_for(&child.id, "depth-raised").to_tool_ctx(),
    )
    .await
    .unwrap();
    let payload: serde_json::Value = serde_json::from_str(&second.result).unwrap();
    let grandchild = h
        .storage
        .load_session(payload["actor_id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(grandchild.spawn_depth, 3);
    assert_eq!(
        grandchild.parent_session_id.as_deref(),
        Some(child.id.as_str())
    );
    assert_eq!(grandchild.root_session_id, h.parent_session_id);
}

#[tokio::test]
async fn spawn_depth_rejects_forged_observations_and_durable_parent_edges_before_persistence() {
    // The legacy Storage adapter can contain malformed saved lineage too; it
    // must reach the same creation policy as the strict V2-backed adapter.
    let h = build_test_harness_with_storage(None, None, false).await;
    h.adapter
        .config
        .write()
        .await
        .subagents_mut()
        .max_spawn_depth = Some(8);
    let parent = nested_parent_at_depth(&h, 2).await;
    let before = h.adapter.session_store.list_index_entries().await.len();
    for field in ["depth", "root", "parent", "birth"] {
        let mut forged = parent.clone();
        match field {
            "depth" => forged.spawn_depth = 1,
            "root" => forged.root_session_id = "another-root".into(),
            "parent" => forged.parent_session_id = Some(h.parent_session_id.clone()),
            "birth" => forged.created_at += chrono::Duration::seconds(1),
            _ => unreachable!(),
        }
        let id = format!("forged-{field}");
        let error = child_session::create_child_action(
            h.adapter.as_ref(),
            spawn_depth_input(&h, forged, &id),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("lineage"), "{field}: {error}");
        assert!(h.storage.load_session(&id).await.unwrap().is_none());
    }
    // Both the caller and durable parent agree on this forged depth. Walking
    // its actual parent proves that the claimed edge is still invalid.
    let mut malformed = parent.clone();
    malformed.spawn_depth = 3;
    h.storage.save_session(&malformed).await.unwrap();
    let error = child_session::create_child_action(
        h.adapter.as_ref(),
        spawn_depth_input(&h, malformed, "malformed-edge-child"),
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("lineage"), "{error}");
    assert!(h
        .storage
        .load_session("malformed-edge-child")
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        h.adapter.session_store.list_index_entries().await.len(),
        before
    );
    assert_eq!(h.activation.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn spawn_depth_above_default_preserves_child_tree_inspection() {
    let h = build_test_harness_with_storage(None, None, true).await;
    h.adapter
        .config
        .write()
        .await
        .subagents_mut()
        .max_spawn_depth = Some(6);
    let parent = nested_parent_at_depth(&h, 5).await;
    let created = child_session::create_child_action(
        h.adapter.as_ref(),
        spawn_depth_input(&h, parent.clone(), "depth-six-child"),
    )
    .await
    .unwrap();
    let page = child_session::owned_tree::inspect_owned_tree(
        h.adapter.session_store.as_ref(),
        &parent.id,
        None,
    )
    .await
    .unwrap();
    assert!(page["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|node| node["actor_id"] == created.child_session_id));
}

#[tokio::test]
async fn create_with_wait_true_suspends_and_registers_wait() {
    let harness = build_test_harness().await;
    let result = invoke_completed(
        &harness.tool,
        json!({
            "action": "create",
            "title": "Blocking Child",
            "responsibility": "Do one thing",
            "prompt": "Do it",
            "subagent_type": "general-purpose",
            "workspace": harness.workspace_path.to_string_lossy(),
            "wait": true
        }),
        ctx_for(&harness.parent_session_id, "tc_create_wait").to_tool_ctx(),
    )
    .await
    .expect("create should succeed");

    assert_eq!(
        result.display_preference.as_deref(),
        Some("runtime_control:waiting_for_children"),
        "create wait=true must suspend the parent"
    );

    let parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    let wait = parent
        .agent_runtime_state
        .expect("runtime state")
        .waiting_for_children
        .expect("wait registered");
    assert_eq!(wait.child_session_ids.len(), 1);
}

#[cfg(unix)]
#[tokio::test]
async fn compact_and_legacy_child_waits_reject_a_live_exec_without_consuming_it() {
    let harness = build_test_harness().await;
    // The shell workspace registry is process-wide. Other harnesses reuse
    // "root-session" and can remove their temporary directories concurrently.
    let session = Session::new(format!("exec-wait-{}", Uuid::new_v4()), "gpt-5");
    harness.storage.save_session(&session).await.unwrap();
    let owner = &session.id;
    bamboo_agent_core::workspace_state::publish_resolved_workspace(
        owner,
        harness.workspace_path.clone(),
    );
    let ToolOutcome::Completed(start) = bamboo_tools::tools::ExecCommandTool::new()
        .invoke(
            json!({"cmd":"cat","interactive":true,"yield_time_ms":250}),
            ctx_for(owner, "exec-start").to_tool_ctx(),
        )
        .await
        .unwrap()
    else {
        panic!("expected a running command");
    };
    let start: serde_json::Value = serde_json::from_str(&start.result).unwrap();
    let handle = start["session_id"].as_str().unwrap();
    for args in [
        json!({"intent":"wait","target":handle}),
        json!({"action":"wait","child_session_ids":["other-child",handle]}),
    ] {
        let error = invoke_completed(
            &harness.tool,
            args,
            ctx_for(owner, "child-wait").to_tool_ctx(),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("write_stdin"), "{error}");
    }
    let ToolOutcome::Completed(pulled) = bamboo_tools::tools::WriteStdinTool::new()
        .invoke(
            json!({"session_id":handle,"chars":"still here","eof":true,"yield_time_ms":5000}),
            ctx_for(owner, "exec-finish").to_tool_ctx(),
        )
        .await
        .unwrap()
    else {
        panic!("expected a terminal result");
    };
    let output: serde_json::Value = serde_json::from_str(&pulled.result).unwrap();
    assert_eq!(output["output"], "still here");
    assert_eq!(output["exit_code"], 0);
    let parent = harness.storage.load_session(owner).await.unwrap().unwrap();
    assert!(parent.agent_runtime_state.as_ref().is_none_or(|runtime| {
        runtime.waiting_for_children.is_none() && !runtime.has_background_wait()
    }));
}

#[tokio::test]
async fn wait_action_with_explicit_children_suspends_and_registers() {
    let harness = build_test_harness().await;
    // The jsonl-backed harness has no child index, so nothing is positively
    // reported terminal and every requested id must be KEPT (issue #546:
    // unknown ≠ finished — only index-confirmed terminal ids are dropped; a
    // truly bogus id is rescued by the child-wait watchdog at runtime).
    let result = invoke_completed(
        &harness.tool,
        json!({
            "action": "wait",
            "child_session_ids": ["k1", "k2", "k3"],
            "wait_for": "any"
        }),
        ctx_for(&harness.parent_session_id, "tc_wait").to_tool_ctx(),
    )
    .await
    .expect("wait should succeed");

    assert_eq!(
        result.display_preference.as_deref(),
        Some("runtime_control:waiting_for_children"),
        "wait must suspend the parent"
    );
    let payload: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    assert_eq!(payload["status"].as_str(), Some("waiting"));
    assert_eq!(payload["wait_for"].as_str(), Some("any"));
    assert_eq!(
        payload["already_terminal_child_ids"]
            .as_array()
            .map(Vec::len),
        Some(0),
        "nothing may be dropped when the index reports no terminal children: {payload}"
    );

    let parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    let mut stale_runner = parent.clone();
    let wait = parent
        .agent_runtime_state
        .unwrap()
        .waiting_for_children
        .unwrap();
    assert_eq!(
        wait.child_session_ids,
        vec!["k1".to_string(), "k2".to_string(), "k3".to_string()]
    );
    assert_eq!(wait.wait_for, ChildWaitPolicy::Any);
    assert_eq!(wait.registered_by_tool_call_id.as_deref(), Some("tc_wait"));

    // Completion after the runner's pipeline read must still win at the final
    // merge-save boundary for this explicit tool wait.
    let mut completed = stale_runner.clone();
    let runtime = completed.agent_runtime_state.as_mut().unwrap();
    runtime.waiting_for_children = None;
    runtime.status = bamboo_domain::session::runtime_state::AgentStatusState::Idle;
    runtime.suspension = None;
    completed.metadata.remove("runtime.suspend_reason");
    harness.storage.save_session(&completed).await.unwrap();
    harness
        .adapter
        .persistence
        .merge_save_finalized_runtime(&mut stale_runner)
        .await
        .unwrap();
    let finalized = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    assert!(finalized
        .agent_runtime_state
        .as_ref()
        .unwrap()
        .waiting_for_children
        .is_none());
    assert!(!finalized.metadata.contains_key("runtime.suspend_reason"));
}

#[tokio::test]
async fn wait_action_is_noop_when_no_active_children() {
    let harness = build_test_harness().await;
    // No explicit ids and (in the jsonl-backed harness) no derivable active
    // children → must NOT suspend, and must NOT register an empty wait.
    let result = invoke_completed(
        &harness.tool,
        json!({ "action": "wait" }),
        ctx_for(&harness.parent_session_id, "tc_wait_noop").to_tool_ctx(),
    )
    .await
    .expect("wait should succeed");

    assert_ne!(
        result.display_preference.as_deref(),
        Some("runtime_control:waiting_for_children"),
        "wait with no active children must not suspend"
    );
    let payload: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    assert_eq!(payload["status"].as_str(), Some("no_active_children"));

    let parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    assert!(parent
        .agent_runtime_state
        .and_then(|s| s.waiting_for_children)
        .is_none());
}

// (Pure `normalize_title` unit tests live with the helper in
// `bamboo-server-tools` `sub_agent.rs`.)

// -----------------------------------------------------------------------
// Create action tests
// -----------------------------------------------------------------------

#[tokio::test]
async fn create_requires_session_id_in_tool_context() {
    let harness = build_test_harness().await;

    let err = invoke_completed(
        &harness.tool,
        json!({
            "action": "create",
            "title": "demo task",
            "responsibility": "do something",
            "prompt": "do something",
            "subagent_type": "general-purpose",
            "workspace": harness.workspace_path.to_string_lossy()
        }),
        ToolCtx::none("tool_call"),
    )
    .await
    .unwrap_err();

    match err {
        ToolError::Execution(msg) => {
            assert!(msg.contains("SubAgent requires a session_id in tool context"));
        }
        other => panic!("unexpected error: {other:?}"),
    }
}

#[tokio::test]
async fn create_publishes_started_before_fast_completion_and_caches_latest() {
    let mut harness = build_test_harness().await;
    let mut parent_runner = AgentRunner::new();
    parent_runner.status = bamboo_engine::AgentStatus::Running;
    harness
        .agent_runners
        .write()
        .await
        .insert(harness.parent_session_id.clone(), parent_runner);

    let result = invoke_completed(
        &harness.tool,
        json!({
            "action": "create",
            "title": "Child A",
            "responsibility": "Investigate one module",
            "prompt": "Read module and summarize",
            "subagent_type": "general-purpose",
            "workspace": harness.workspace_path.to_string_lossy()
        }),
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id: "tool_call_1",
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx(),
    )
    .await
    .expect("SubAgent should enqueue a child session");

    let parsed_result: serde_json::Value =
        serde_json::from_str(&result.result).expect("tool result should be JSON");
    let child_session_id = parsed_result
        .get("child_session_id")
        .and_then(|v| v.as_str())
        .expect("tool result should include child_session_id")
        .to_string();

    let lifecycle = tokio::time::timeout(Duration::from_secs(2), async {
        let mut lifecycle = Vec::new();
        while lifecycle.len() < 2 {
            match harness.parent_rx.recv().await {
                Ok(AgentEvent::SubAgentStarted {
                    parent_session_id: pid,
                    child_session_id: cid,
                    ..
                }) if cid == child_session_id => lifecycle.push(("started", pid, cid)),
                Ok(AgentEvent::SubAgentCompleted {
                    parent_session_id: pid,
                    child_session_id: cid,
                    ..
                }) if cid == child_session_id => lifecycle.push(("completed", pid, cid)),
                Ok(_) => continue,
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => {
                    panic!("parent stream closed before child lifecycle completed")
                }
            }
        }
        lifecycle
    })
    .await
    .expect("should receive the fast child lifecycle quickly");

    assert_eq!(lifecycle[0].0, "started");
    assert_eq!(lifecycle[1].0, "completed");
    assert!(lifecycle.iter().all(|(_, parent_id, child_id)| parent_id
        == &harness.parent_session_id
        && child_id == &child_session_id));

    let runners = harness.agent_runners.read().await;
    let parent_runner = runners
        .get(&harness.parent_session_id)
        .expect("parent runner retained");
    let cached_child_lifecycle = parent_runner
        .last_critical_events
        .iter()
        .filter(|event| match event {
            AgentEvent::SubAgentStarted {
                child_session_id: event_child_id,
                ..
            }
            | AgentEvent::SubAgentCompleted {
                child_session_id: event_child_id,
                ..
            } => event_child_id == &child_session_id,
            _ => false,
        })
        .collect::<Vec<_>>();
    assert_eq!(cached_child_lifecycle.len(), 1);
    assert!(matches!(
        cached_child_lifecycle[0],
        AgentEvent::SubAgentCompleted {
            child_session_id: cached_child_id,
            ..
        } if cached_child_id == &child_session_id
    ));
}

#[tokio::test]
async fn create_uses_async_subagent_model_resolver() {
    let resolver: crate::tools::SubagentModelResolver = Arc::new(|subagent_type: String| {
        Box::pin(async move {
            assert_eq!(subagent_type, "coder");
            Some(
                bamboo_domain::ProviderModelRef::new("openai", "gpt-resolved-coder")
                    .with_reasoning_effort(bamboo_domain::ReasoningEffort::Low),
            )
        })
    });
    let harness = build_test_harness_with_resolver(Some(resolver)).await;

    let result = invoke_completed(
        &harness.tool,
        json!({
            "action": "create",
            "title": "Coder Child",
            "responsibility": "Implement a focused change",
            "prompt": "Patch one file",
            "subagent_type": "coder",
            "workspace": harness.workspace_path.to_string_lossy(),
            "auto_run": false
        }),
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id: "tool_call_async_resolver",
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx(),
    )
    .await
    .expect("SubAgent should create a child using async model resolver");

    let payload: serde_json::Value =
        serde_json::from_str(&result.result).expect("tool result should be JSON");
    assert_eq!(payload["model"], "gpt-resolved-coder");
    assert_eq!(payload["reasoning_effort"], "low");

    let child_id = payload["child_session_id"]
        .as_str()
        .expect("child_session_id should be present");
    let child = harness
        .storage
        .load_session(child_id)
        .await
        .unwrap()
        .expect("child session should exist");
    assert_eq!(child.model, "gpt-resolved-coder");
    assert_eq!(
        child.model_ref,
        Some(
            bamboo_domain::ProviderModelRef::new("openai", "gpt-resolved-coder")
                .with_reasoning_effort(bamboo_domain::ReasoningEffort::Low),
        )
    );
    assert_eq!(
        child.reasoning_effort,
        Some(bamboo_domain::ReasoningEffort::Low)
    );
    assert_eq!(
        child.metadata.get("provider_name").map(String::as_str),
        Some("openai")
    );
}

async fn configure_test_runtime_models(harness: &TestHarness, models: &[&str]) {
    let mut config = harness.adapter.config.write().await;
    config.default_provider_instance = Some("relay".into());
    config.provider_instances.insert(
        "relay".into(),
        serde_json::from_value(json!({
            "provider_type": "openai",
            "runtime_models": models
        }))
        .unwrap(),
    );
}

#[tokio::test]
async fn runtime_model_admission_rejects_create_before_save_and_allows_custom_ids_offline() {
    let harness = build_test_harness_with_storage(None, None, true).await;
    configure_test_runtime_models(&harness, &["gpt-5", "private/custom-child"]).await;
    let before = harness
        .adapter
        .session_store
        .list_index_entries()
        .await
        .len();
    let create = |model: &str| {
        json!({
            "action": "create", "title": "Selected model", "responsibility": "Return a result",
            "prompt": "Use this explicitly selected model", "workspace": harness.workspace_path,
            "model": model, "auto_run": false
        })
    };
    let error = invoke_completed(
        &harness.tool,
        create("relay:upstream-only"),
        subagent_test_ctx(&harness.parent_session_id, "deny-upstream-model"),
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("not admitted"));
    assert_eq!(
        harness
            .adapter
            .session_store
            .list_index_entries()
            .await
            .len(),
        before
    );
    assert!(harness.agent_runners.read().await.is_empty());

    let result = invoke_completed(
        &harness.tool,
        create("relay:private/custom-child"),
        subagent_test_ctx(&harness.parent_session_id, "admit-private-model"),
    )
    .await
    .unwrap();
    let result: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    let child = harness
        .storage
        .load_session(result["child_session_id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(child.model, "private/custom-child");
    assert_eq!(child.model_ref.unwrap().provider, "relay");
    assert_eq!(harness.activation.calls.load(Ordering::SeqCst), 0);

    configure_test_runtime_models(&harness, &["private/custom-child"]).await;
    let mut inherited = create("unused");
    inherited.as_object_mut().unwrap().remove("model");
    let error = invoke_completed(
        &harness.tool,
        inherited,
        subagent_test_ctx(&harness.parent_session_id, "deny-inherited-model"),
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("not admitted"));
    assert!(error.to_string().contains("gpt-5"));
    assert_eq!(
        harness
            .adapter
            .session_store
            .list_index_entries()
            .await
            .len(),
        before + 1
    );
}

#[tokio::test]
async fn runtime_model_admission_rejects_bare_child_override_under_parent_model_ref() {
    let harness = build_test_harness_with_storage(None, None, true).await;
    configure_test_runtime_models(&harness, &["gpt-5"]).await;
    let mut parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    parent.model_ref = Some(bamboo_domain::ProviderModelRef::new("relay", "gpt-5"));
    parent.set_provider_name("relay");
    harness.storage.save_session(&parent).await.unwrap();
    let error = child_session::create_child_action(
        harness.adapter.as_ref(),
        child_session::CreateChildInput {
            parent_session: parent,
            child_id: "unadmitted-bare-child".into(),
            title: "Denied bare model".into(),
            responsibility: "Return a result".into(),
            assignment_prompt: "Return a result".into(),
            subagent_type: "coder".into(),
            workspace: harness.workspace_path.to_string_lossy().into_owned(),
            workspace_source: bamboo_engine::project_context::WorkspaceSource::Explicit,
            model_override: Some("upstream-only".into()),
            model_ref_override: None,
            runtime_metadata: HashMap::new(),
            read_only: false,
            auto_run: false,
            reasoning_effort: None,
            lifecycle: None,
            resident_name: None,
            resident_context: None,
            disabled_tools: None,
            context_fork: None,
        },
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("not admitted"));
    assert!(harness
        .storage
        .load_session("unadmitted-bare-child")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn runtime_model_admission_rejects_resolved_defaults_and_named_profile_models() {
    let resolver: crate::tools::SubagentModelResolver = Arc::new(|_| {
        Box::pin(async {
            Some(bamboo_domain::ProviderModelRef::new(
                "relay",
                "upstream-only",
            ))
        })
    });
    let harness = build_test_harness_with_storage(Some(resolver), None, true).await;
    configure_test_runtime_models(&harness, &["gpt-5"]).await;
    let agents = harness
        .adapter
        .session_store
        .bamboo_home_dir()
        .join("agents");
    tokio::fs::create_dir_all(&agents).await.unwrap();
    tokio::fs::write(
        agents.join("reviewer.md"),
        "---\nschema_version: 1\nname: reviewer\ndescription: Focused review role\nmodel_hint: relay:profile-only\ntools:\n  allow: [Read, Glob]\n---\nReview the assigned work without changing files.\n",
    )
    .await
    .unwrap();
    let before = harness
        .adapter
        .session_store
        .list_index_entries()
        .await
        .len();
    for (role, rejected_model) in [("coder", "upstream-only"), ("reviewer", "profile-only")] {
        let error = invoke_completed(
            &harness.tool,
            json!({"action": "create", "title": "Role model admission", "responsibility": "Complete this role",
                "prompt": "Work on the assigned role", "subagent_type": role,
                "workspace": harness.workspace_path, "auto_run": false}),
            subagent_test_ctx(&harness.parent_session_id, "deny-role-model"),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("not admitted"), "{error}");
        assert!(error.to_string().contains(rejected_model), "{error}");
        assert_eq!(
            harness
                .adapter
                .session_store
                .list_index_entries()
                .await
                .len(),
            before
        );
    }
}

#[tokio::test]
async fn runtime_model_admission_rejects_update_run_and_send_without_mutation_or_activation() {
    let harness = build_test_harness_with_storage(None, None, true).await;
    configure_test_runtime_models(&harness, &["gpt-5"]).await;
    let before_child = serde_json::to_value(
        harness
            .storage
            .load_session(&harness.child_session_id)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let before_parent = serde_json::to_value(
        harness
            .storage
            .load_session(&harness.parent_session_id)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let error = invoke_completed(
        &harness.tool,
        json!({"action": "update", "child_session_id": harness.child_session_id,
            "model": "relay:upstream-only", "auto_run": true}),
        subagent_test_ctx(&harness.parent_session_id, "deny-model-update"),
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("not admitted"));

    configure_test_runtime_models(&harness, &[]).await;
    for args in [
        json!({"action": "run", "child_session_id": harness.child_session_id}),
        json!({"action": "send_message", "child_session_id": harness.child_session_id,
            "message": "A new task", "auto_run": true}),
    ] {
        let error = invoke_completed(
            &harness.tool,
            args,
            subagent_test_ctx(&harness.parent_session_id, "deny-revoked-child"),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("not admitted"));
    }
    assert_eq!(
        serde_json::to_value(
            harness
                .storage
                .load_session(&harness.child_session_id)
                .await
                .unwrap()
                .unwrap()
        )
        .unwrap(),
        before_child
    );
    assert_eq!(
        serde_json::to_value(
            harness
                .storage
                .load_session(&harness.parent_session_id)
                .await
                .unwrap()
                .unwrap()
        )
        .unwrap(),
        before_parent
    );
    let backlog = harness
        .session_inbox
        .inspect(&harness.child_session_id)
        .await
        .unwrap();
    assert_eq!(backlog.pending, 0);
    assert_eq!(backlog.claimed, 0);
    assert_eq!(harness.activation.calls.load(Ordering::SeqCst), 0);
    assert!(harness.agent_runners.read().await.is_empty());
}

#[tokio::test]
async fn runtime_model_admission_rejects_revoked_resident_before_reuse_side_effects() {
    let harness = build_test_harness_with_storage(None, None, true).await;
    let mut child = harness
        .storage
        .load_session(&harness.child_session_id)
        .await
        .unwrap()
        .unwrap();
    child.metadata.insert("lifecycle".into(), "resident".into());
    child
        .metadata
        .insert("resident_name".into(), "stable-worker".into());
    harness.storage.save_session(&child).await.unwrap();
    let before = serde_json::to_value(&child).unwrap();
    configure_test_runtime_models(&harness, &[]).await;
    for context in ["reset", "accumulate"] {
        let error = invoke_completed(
            &harness.tool,
            json!({"action": "create", "lifecycle": "resident", "name": "stable-worker",
                "context": context, "title": "New resident task", "responsibility": "New task",
                "prompt": "Replace the old assignment", "workspace": harness.workspace_path,
                "auto_run": true}),
            subagent_test_ctx(&harness.parent_session_id, "deny-resident-reuse"),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("not admitted"));
        assert_eq!(
            serde_json::to_value(
                harness
                    .storage
                    .load_session(&harness.child_session_id)
                    .await
                    .unwrap()
                    .unwrap()
            )
            .unwrap(),
            before
        );
    }
    assert_eq!(harness.activation.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn supervisor_resident_reset_and_accumulate_stay_ordinary_in_canonical_v2() {
    let harness = build_test_harness_with_storage(None, None, true).await;
    let canonical: Arc<dyn Storage> = harness.adapter.session_store.clone();
    assert!(Arc::ptr_eq(&harness.storage, &canonical));
    let receipt = harness
        .storage
        .get_or_create_default_supervisor("gpt-5")
        .await
        .unwrap();
    let expected_identity = bamboo_domain::SessionAuthorityIdentity::Supervisor {
        incarnation_id: receipt.incarnation_id,
    };
    assert_eq!(
        harness
            .storage
            .load_session(&receipt.session_id)
            .await
            .unwrap()
            .unwrap()
            .authority_identity,
        expected_identity
    );

    let first_brief = "First Supervisor resident assignment";
    let reset_brief = "Replacement Supervisor resident assignment";
    let accumulated_brief = "Additional Supervisor resident assignment";
    let mut resident_id = None;
    for (step, context, brief) in [
        (0, "reset", first_brief),
        (1, "reset", reset_brief),
        (2, "accumulate", accumulated_brief),
    ] {
        let result = invoke_completed(
            &harness.tool,
            json!({
                "action": "create",
                "lifecycle": "resident",
                "name": "supervisor-resident",
                "context": context,
                "title": format!("Supervisor resident task {step}"),
                "responsibility": "Inspect one bounded task",
                "prompt": brief,
                "workspace": harness.workspace_path.to_string_lossy(),
                "auto_run": false
            }),
            subagent_test_ctx(&receipt.session_id, &format!("supervisor-resident-{step}")),
        )
        .await
        .expect("real SubAgent create or reuse must succeed");
        let payload: serde_json::Value = serde_json::from_str(&result.result).unwrap();
        let id = payload["child_session_id"].as_str().unwrap().to_string();
        assert_eq!(payload["reused"], json!(step != 0));
        if let Some(previous_id) = resident_id.as_ref() {
            assert_eq!(
                &id, previous_id,
                "reset and accumulate must reuse the resident"
            );
        } else {
            resident_id = Some(id.clone());
        }
        // No manual index mirroring: the production V2 save must make the
        // resident discoverable by the next real SubAgent invocation.
        let child = harness.storage.load_session(&id).await.unwrap().unwrap();
        assert!(child.authority_identity.is_ordinary(), "step {step}");
        assert_eq!(
            child.parent_session_id.as_deref(),
            Some(receipt.session_id.as_str())
        );
        assert_eq!(child.root_session_id, receipt.session_id);
        assert!(child.messages.last().unwrap().content.contains(brief));
        if step > 0 {
            assert!(!child
                .messages
                .iter()
                .any(|message| message.content.contains(first_brief)));
            assert_eq!(
                child.metadata.get("assignment_prompt").map(String::as_str),
                Some(reset_brief)
            );
        }
        if step == 2 {
            assert!(child
                .messages
                .iter()
                .any(|message| message.content.contains(reset_brief)));
        }
        assert_eq!(
            harness
                .storage
                .load_root_authority(&receipt.session_id)
                .await
                .unwrap()
                .unwrap()
                .authority_identity,
            expected_identity,
            "resident provisioning must preserve the parent incarnation"
        );
    }
}

#[tokio::test]
async fn resident_create_reuses_same_child_session() {
    let harness = build_test_harness().await;
    let workspace = tempfile::tempdir().expect("workspace");
    let ctx = |tcid: &'static str| ToolExecutionContext {
        executing_supervisor: None,
        session_id: Some(harness.parent_session_id.as_str()),
        root_session_id: None,
        tool_call_id: tcid,
        event_tx: None,
        available_tool_schemas: None,
        bypass_permissions: false,
        auto_approve_permissions: false,
        plan_read_only: false,
        can_async_resume: false,
        bash_completion_sink: None,
        pre_parsed_args: None,
    };
    let create = |name_task: &'static str, prompt: &'static str| {
        json!({
            "action": "create",
            "lifecycle": "resident",
            "name": "essayist",
            "title": name_task,
            "responsibility": "Write a short essay",
            "prompt": prompt,
            "workspace": workspace.path(),
            "auto_run": false
        })
    };

    // First resident create: spins up the essayist.
    let r1 = invoke_completed(
        &harness.tool,
        create("Essay: 溪流", "Write ~150 words about 溪流."),
        ctx("tc1").to_tool_ctx(),
    )
    .await
    .expect("first resident create");
    let p1: serde_json::Value = serde_json::from_str(&r1.result).unwrap();
    let id1 = p1["child_session_id"].as_str().unwrap().to_string();
    assert_eq!(p1["reused"], json!(false));
    assert_eq!(p1["lifecycle"], "resident");

    // In production storage and the session index are the SAME SessionStoreV2,
    // so a child save auto-indexes (find_resident_child reads that index). This
    // harness uses a separate index store, so mirror the production effect by
    // indexing the freshly-created resident explicitly.
    let child1 = harness
        .storage
        .load_session(&id1)
        .await
        .unwrap()
        .expect("child1 saved");
    harness
        .adapter
        .session_store
        .save_session(&child1)
        .await
        .unwrap();

    // Second resident create with the SAME name: reuses the same session.
    let r2 = invoke_completed(
        &harness.tool,
        create("Essay: 山峰", "Write ~150 words about 山峰."),
        ctx("tc2").to_tool_ctx(),
    )
    .await
    .expect("second resident create");
    let p2: serde_json::Value = serde_json::from_str(&r2.result).unwrap();
    assert_eq!(
        p2["child_session_id"].as_str().unwrap(),
        id1,
        "resident reuse must return the same child session"
    );
    assert_eq!(p2["reused"], json!(true));

    // The reused child carries the resident metadata tags.
    let child = harness
        .storage
        .load_session(&id1)
        .await
        .unwrap()
        .expect("child exists");
    assert!(child.authority_identity.is_ordinary());
    assert_eq!(
        child.metadata.get("lifecycle").map(String::as_str),
        Some("resident")
    );
    assert_eq!(
        child.metadata.get("resident_name").map(String::as_str),
        Some("essayist")
    );

    // A one-shot create makes a DIFFERENT session.
    let r3 = invoke_completed(
        &harness.tool,
        json!({
            "action": "create",
            "title": "OneShot",
            "responsibility": "Independent task",
            "prompt": "Do something unrelated.",
            "workspace": workspace.path(),
            "auto_run": false
        }),
        ctx("tc3").to_tool_ctx(),
    )
    .await
    .expect("oneshot create");
    let p3: serde_json::Value = serde_json::from_str(&r3.result).unwrap();
    assert_ne!(
        p3["child_session_id"].as_str().unwrap(),
        id1,
        "one-shot create must be a new session"
    );
}

#[tokio::test]
async fn root_stays_contract_free_while_oneshot_and_resident_children_get_it_once() {
    let harness = build_test_harness().await;
    let mut child_prompts = Vec::new();

    for (title, lifecycle, name, call_id) in [
        ("One-shot contract", None, None, "contract-oneshot"),
        (
            "Resident contract",
            Some("resident"),
            Some("contract-resident"),
            "contract-resident",
        ),
    ] {
        let mut request = json!({
            "action": "create",
            "title": title,
            "responsibility": "Inspect one bounded path",
            "prompt": "Read one file and report evidence.",
            "subagent_type": "contract-probe",
            "workspace": harness.workspace_path.to_string_lossy(),
            "auto_run": false
        });
        if let Some(lifecycle) = lifecycle {
            request["lifecycle"] = json!(lifecycle);
        }
        if let Some(name) = name {
            request["name"] = json!(name);
        }

        let result = invoke_completed(
            &harness.tool,
            request,
            subagent_test_ctx(&harness.parent_session_id, call_id),
        )
        .await
        .expect("child create with delegation contract");
        let payload: serde_json::Value = serde_json::from_str(&result.result).unwrap();
        let child = harness
            .storage
            .load_session(payload["child_session_id"].as_str().unwrap())
            .await
            .unwrap()
            .expect("created child");
        let base = child
            .metadata
            .get("base_system_prompt")
            .expect("child base prompt")
            .clone();
        assert_eq!(
            base.matches(child_session::SUBAGENT_DELEGATION_CONTRACT_VERSION)
                .count(),
            1
        );
        assert_eq!(
            base.matches(child_session::SUBAGENT_DELEGATION_CONTRACT_START_MARKER)
                .count(),
            1
        );
        assert_eq!(
            child
                .messages
                .iter()
                .filter(|message| matches!(message.role, Role::System))
                .count(),
            1
        );
        assert_eq!(
            child.messages[0].content, base,
            "persisted base and child system message must be identical"
        );
        let assignment = child.messages.last().expect("assignment message");
        assert!(matches!(assignment.role, Role::User));
        assert!(assignment.content.starts_with("Delegated child assignment"));
        assert_eq!(assignment.content.matches("## ").count(), 6);
        assert!(!assignment
            .content
            .contains(child_session::SUBAGENT_DELEGATION_CONTRACT_VERSION));
        child_prompts.push(base);
    }

    assert_eq!(
        child_prompts[0], child_prompts[1],
        "one-shot and resident children must receive the same child contract"
    );
    let root = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .expect("root session");
    assert!(!root
        .metadata
        .values()
        .any(|value| value.contains(child_session::SUBAGENT_DELEGATION_CONTRACT_VERSION)));
    assert!(!root.messages.iter().any(|message| message
        .content
        .contains(child_session::SUBAGENT_DELEGATION_CONTRACT_VERSION)));
}

#[tokio::test]
async fn resident_reuse_caller_cancel_after_stop_still_queues_replacement_task() {
    let mut harness = build_test_harness_with_storage(None, None, true).await;
    let first = invoke_completed(
        &harness.tool,
        json!({
            "action": "create",
            "lifecycle": "resident",
            "name": "steady-worker",
            "title": "First task",
            "responsibility": "Handle one task",
            "prompt": "Original task",
            "workspace": harness.workspace_path.to_string_lossy(),
            "auto_run": false,
        }),
        subagent_test_ctx(&harness.parent_session_id, "resident-initial"),
    )
    .await
    .unwrap();
    let first_payload: serde_json::Value = serde_json::from_str(&first.result).unwrap();
    let child_id = first_payload["child_session_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        harness
            .adapter
            .find_resident_child(&harness.parent_session_id, "steady-worker")
            .await
            .as_deref(),
        Some(child_id.as_str())
    );
    let cancel_token = {
        let mut runners = harness.agent_runners.write().await;
        let mut runner = AgentRunner::new();
        runner.status = AgentStatus::Running;
        let cancel_token = runner.cancel_token.clone();
        runners.insert(child_id.clone(), runner);
        cancel_token
    };
    let runners_for_status = harness.agent_runners.clone();
    let child_id_for_status = child_id.clone();
    let waiter = tokio::spawn(async move {
        cancel_token.cancelled().await;
        let mut runners = runners_for_status.write().await;
        if let Some(runner) = runners.get_mut(&child_id_for_status) {
            runner.status = AgentStatus::Cancelled;
        }
    });
    let port = Arc::new(WaitOrderPort::new(
        harness.adapter.clone(),
        harness.storage.clone(),
    ));
    port.expect_wait_on_enqueue.store(false, Ordering::SeqCst);
    port.hold_after_interrupt.store(true, Ordering::SeqCst);
    let tool = Arc::new(SubAgentTool::new(port.clone(), harness.adapter.clone()));
    let parent_id = harness.parent_session_id.clone();
    let workspace = harness.workspace_path.to_string_lossy().to_string();
    let entered = port.interrupt_completed.notified();
    let mut outer = tokio::spawn(async move {
        invoke_completed(
            &tool,
            json!({
                "action": "create",
                "lifecycle": "resident",
                "name": "steady-worker",
                "context": "reset",
                "title": "Replacement task",
                "responsibility": "Handle replacement",
                "prompt": "Replacement task after stop",
                "workspace": workspace,
                "auto_run": true,
                "wait": false,
            }),
            subagent_test_ctx(&parent_id, "resident-reuse-after-stop"),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            _ = entered => {}
            outcome = &mut outer => panic!("resident reuse ended before stopping old run: {outcome:?}"),
        }
    })
    .await
    .expect("resident old run must stop before caller cancellation");
    outer.abort();
    assert!(outer.await.unwrap_err().is_cancelled());
    port.release_interrupt.notify_one();
    tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("resident old run cancellation must signal the waiter")
        .expect("waiter task should finish");

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match harness.parent_rx.recv().await {
                Ok(AgentEvent::SubAgentStarted {
                    child_session_id, ..
                }) if child_session_id == child_id => break,
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(error) => panic!("parent event stream closed: {error}"),
            }
        }
    })
    .await
    .expect("replacement resident task must be queued after caller abort");
    let child = harness
        .storage
        .load_session(&child_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        child.metadata.get("assignment_prompt").map(String::as_str),
        Some("Replacement task after stop")
    );
}

#[tokio::test]
async fn resident_create_reset_and_accumulate_share_complete_background_aware_frame() {
    let harness = build_test_harness_with_storage(None, None, true).await;
    let mut parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .expect("parent");
    parent.add_message(Message::system("root-only secret policy"));
    parent.add_message(Message::user("initial parent input"));
    parent.add_message(Message::assistant("initial parent response", None));
    harness.storage.save_session(&parent).await.unwrap();

    let first_brief = "First complete brief.\nAcceptance: show first evidence.";
    let first = invoke_completed(
        &harness.tool,
        json!({
            "action": "create",
            "lifecycle": "resident",
            "name": "contract-lifecycle",
            "context": "reset",
            "title": "First resident task",
            "responsibility": "Inspect first path",
            "prompt": first_brief,
            "subagent_type": "researcher",
            "workspace": harness.workspace_path.to_string_lossy(),
            "fork_last_messages": 3,
            "auto_run": false
        }),
        subagent_test_ctx(&harness.parent_session_id, "resident-contract-first"),
    )
    .await
    .expect("first resident create");
    let first_payload: serde_json::Value = serde_json::from_str(&first.result).unwrap();
    let resident_id = first_payload["child_session_id"]
        .as_str()
        .unwrap()
        .to_string();
    let first_child = harness
        .storage
        .load_session(&resident_id)
        .await
        .unwrap()
        .expect("first resident");
    let first_background = child_session::render_forked_parent_context(&parent, 3).unwrap();
    let first_expected = child_session::format_child_assignment_with_background(
        "First resident task",
        "Inspect first path",
        "researcher",
        first_brief,
        Some(&first_background),
    );
    assert_eq!(first_child.messages.last().unwrap().content, first_expected);
    assert!(!first_expected.contains("root-only secret policy"));
    assert!(first_expected.contains("initial parent input"));
    assert!(first_expected.contains("initial parent response"));
    assert!(
        first_expected.find("</forked-parent-background>").unwrap()
            < first_expected
                .find("## 3. Allowed actions and mutation scope")
                .unwrap()
    );
    assert_eq!(
        first_child
            .metadata
            .get("assignment_prompt")
            .map(String::as_str),
        Some(first_brief)
    );
    harness
        .adapter
        .session_store
        .save_session(&first_child)
        .await
        .unwrap();

    parent.add_message(Message::user("reset-only parent background"));
    harness.storage.save_session(&parent).await.unwrap();
    let reset_brief = "Reset complete brief.\nAcceptance: show reset evidence.";
    let reset = invoke_completed(
        &harness.tool,
        json!({
            "action": "create",
            "lifecycle": "resident",
            "name": "contract-lifecycle",
            "context": "reset",
            "title": "Reset resident task",
            "responsibility": "Inspect reset path",
            "prompt": reset_brief,
            "subagent_type": "audit-worker",
            "workspace": harness.workspace_path.to_string_lossy(),
            "fork_last_messages": 1,
            "auto_run": false
        }),
        subagent_test_ctx(&harness.parent_session_id, "resident-contract-reset"),
    )
    .await
    .expect("resident reset reuse");
    let reset_payload: serde_json::Value = serde_json::from_str(&reset.result).unwrap();
    assert_eq!(reset_payload["child_session_id"], resident_id);
    let reset_child = harness
        .storage
        .load_session(&resident_id)
        .await
        .unwrap()
        .expect("reset resident");
    let reset_background = child_session::render_forked_parent_context(&parent, 1).unwrap();
    let reset_expected = child_session::format_child_assignment_with_background(
        "Reset resident task",
        "Inspect reset path",
        "audit-worker",
        reset_brief,
        Some(&reset_background),
    );
    assert_eq!(reset_child.messages.last().unwrap().content, reset_expected);
    assert!(!reset_child
        .messages
        .last()
        .unwrap()
        .content
        .contains(first_brief));
    assert_eq!(
        reset_child
            .metadata
            .get("assignment_prompt")
            .map(String::as_str),
        Some(reset_brief)
    );
    assert!(!reset_child
        .metadata
        .get("assignment_prompt")
        .unwrap()
        .contains("forked-parent-background"));

    parent.add_message(Message::user("accumulate-only parent background"));
    harness.storage.save_session(&parent).await.unwrap();
    let accumulate_brief = "Accumulated complete brief.\nAcceptance: show accumulated evidence.";
    let accumulated = invoke_completed(
        &harness.tool,
        json!({
            "action": "create",
            "lifecycle": "resident",
            "name": "contract-lifecycle",
            "context": "accumulate",
            "title": "Accumulated resident task",
            "responsibility": "Inspect accumulated path",
            "prompt": accumulate_brief,
            "subagent_type": "audit-worker",
            "workspace": harness.workspace_path.to_string_lossy(),
            "fork_last_messages": 1,
            "auto_run": false
        }),
        subagent_test_ctx(&harness.parent_session_id, "resident-contract-accumulate"),
    )
    .await
    .expect("resident accumulate reuse");
    let accumulated_payload: serde_json::Value = serde_json::from_str(&accumulated.result).unwrap();
    assert_eq!(accumulated_payload["child_session_id"], resident_id);
    let accumulated_child = harness
        .storage
        .load_session(&resident_id)
        .await
        .unwrap()
        .expect("accumulated resident");
    let accumulated_background = child_session::render_forked_parent_context(&parent, 1).unwrap();
    let accumulated_expected = child_session::format_child_assignment_with_background(
        "Accumulated resident task",
        "Inspect accumulated path",
        "audit-worker",
        accumulate_brief,
        Some(&accumulated_background),
    );
    assert_eq!(
        accumulated_child.messages.last().unwrap().content,
        accumulated_expected
    );
    assert!(accumulated_child
        .messages
        .iter()
        .any(|message| message.content == reset_expected));
    assert_eq!(
        accumulated_child
            .metadata
            .get("assignment_prompt")
            .map(String::as_str),
        Some(reset_brief),
        "accumulate is an appended task message and must not rewrite canonical reset metadata"
    );
    assert!(!accumulated_child
        .metadata
        .get("assignment_prompt")
        .unwrap()
        .contains("forked-parent-background"));
}

#[tokio::test]
async fn resident_reuse_rejects_cross_project_workspace_before_mutating_resident() {
    let harness = build_test_harness().await;
    let workspace_a = tempfile::tempdir().expect("workspace A");
    let workspace_b = tempfile::tempdir().expect("workspace B");
    let project_a = harness
        .project_store
        .create_with_bindings(
            "Project A",
            None,
            vec![bamboo_domain::WorkspaceBinding {
                path: workspace_a.path().to_string_lossy().into_owned(),
                label: None,
                git_common_dir: None,
            }],
        )
        .expect("Project A");
    let project_b = harness
        .project_store
        .create_with_bindings(
            "Project B",
            None,
            vec![bamboo_domain::WorkspaceBinding {
                path: workspace_b.path().to_string_lossy().into_owned(),
                label: None,
                git_common_dir: None,
            }],
        )
        .expect("Project B");
    let mut parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .expect("load parent")
        .expect("parent");
    parent.set_project_id_meta(project_a.id.to_string());
    parent.set_workspace_path_meta(workspace_a.path().to_string_lossy().into_owned());
    harness
        .storage
        .save_session(&parent)
        .await
        .expect("save parent");
    let ctx = |tool_call_id: &'static str| {
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id,
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx()
    };
    let create_args = |workspace: &std::path::Path, title: &str| {
        json!({
            "action": "create",
            "lifecycle": "resident",
            "name": "stable-reviewer",
            "title": title,
            "responsibility": "Review safely",
            "prompt": "Inspect the assigned workspace.",
            "workspace": workspace,
            "auto_run": false
        })
    };

    let created = invoke_completed(
        &harness.tool,
        create_args(workspace_a.path(), "Initial review"),
        ctx("resident-create"),
    )
    .await
    .expect("create resident in Project A");
    let created: serde_json::Value = serde_json::from_str(&created.result).unwrap();
    let resident_id = created["child_session_id"]
        .as_str()
        .expect("resident id")
        .to_string();
    let resident_before = harness
        .storage
        .load_session(&resident_id)
        .await
        .expect("load resident")
        .expect("resident");
    harness
        .adapter
        .session_store
        .save_session(&resident_before)
        .await
        .expect("index resident");
    let runtime_before = bamboo_agent_core::workspace_state::get_workspace(&resident_id);

    let error = invoke_completed(
        &harness.tool,
        create_args(workspace_b.path(), "Must not replace title"),
        ctx("resident-reuse-conflict"),
    )
    .await
    .expect_err("resident reuse must validate workspace before lookup/mutation");
    assert!(
        matches!(error, ToolError::InvalidArguments(ref message) if message.contains("belongs to Project"))
    );
    let resident_after = harness
        .storage
        .load_session(&resident_id)
        .await
        .expect("reload resident")
        .expect("resident");
    assert_eq!(resident_after.title, resident_before.title);
    assert_eq!(
        serde_json::to_value(&resident_after.messages).expect("after messages JSON"),
        serde_json::to_value(&resident_before.messages).expect("before messages JSON")
    );
    assert_eq!(resident_after.metadata, resident_before.metadata);
    assert_eq!(
        resident_after.metadata_version,
        resident_before.metadata_version
    );
    assert_eq!(
        bamboo_engine::project_context::ProjectContextResolver::project_id_from_session(
            &resident_after
        )
        .as_ref(),
        Some(&project_a.id)
    );
    assert_ne!(
        bamboo_engine::project_context::ProjectContextResolver::project_id_from_session(
            &resident_after
        )
        .as_ref(),
        Some(&project_b.id)
    );
    assert_eq!(
        bamboo_agent_core::workspace_state::get_workspace(&resident_id),
        runtime_before
    );
}

#[tokio::test]
async fn resident_reuse_rejects_stale_project_after_root_reassignment_without_mutation() {
    let harness = build_test_harness().await;
    let workspace_a = tempfile::tempdir().expect("workspace A");
    let workspace_b = tempfile::tempdir().expect("workspace B");
    let project_a = harness
        .project_store
        .create_with_bindings(
            "Project A",
            None,
            vec![bamboo_domain::WorkspaceBinding {
                path: workspace_a.path().to_string_lossy().into_owned(),
                label: None,
                git_common_dir: None,
            }],
        )
        .expect("Project A");
    let project_b = harness
        .project_store
        .create_with_bindings(
            "Project B",
            None,
            vec![bamboo_domain::WorkspaceBinding {
                path: workspace_b.path().to_string_lossy().into_owned(),
                label: None,
                git_common_dir: None,
            }],
        )
        .expect("Project B");
    let mut parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    parent.set_project_id_meta(project_a.id.to_string());
    parent.set_workspace_path_meta(workspace_a.path().to_string_lossy().into_owned());
    parent.workspace = Some(workspace_a.path().to_string_lossy().into_owned());
    harness.storage.save_session(&parent).await.unwrap();
    let context = |tool_call_id: &'static str| {
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id,
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx()
    };
    let args = |workspace: &std::path::Path, title: &str| {
        json!({
            "action": "create",
            "lifecycle": "resident",
            "name": "project-stable-resident",
            "title": title,
            "responsibility": "Stay inside the parent Project",
            "prompt": "Inspect the workspace.",
            "workspace": workspace,
            "auto_run": false
        })
    };

    let created = invoke_completed(
        &harness.tool,
        args(workspace_a.path(), "Project A resident"),
        context("resident-project-a"),
    )
    .await
    .expect("create Project A resident");
    let created: serde_json::Value = serde_json::from_str(&created.result).unwrap();
    let resident_id = created["child_session_id"].as_str().unwrap().to_string();
    let before = harness
        .storage
        .load_session(&resident_id)
        .await
        .unwrap()
        .unwrap();
    harness
        .adapter
        .session_store
        .save_session(&before)
        .await
        .expect("index resident");
    let runtime_before = bamboo_agent_core::workspace_state::peek_workspace(&resident_id);

    parent.set_project_id_meta(project_b.id.to_string());
    parent.set_workspace_path_meta(workspace_b.path().to_string_lossy().into_owned());
    parent.workspace = Some(workspace_b.path().to_string_lossy().into_owned());
    harness.storage.save_session(&parent).await.unwrap();

    let error = invoke_completed(
        &harness.tool,
        args(workspace_b.path(), "Must not cross Project"),
        context("resident-project-b"),
    )
    .await
    .expect_err("stale resident must not be silently reassigned");
    assert!(
        matches!(error, ToolError::InvalidArguments(ref message) if message.contains("resident_project_scope_conflict"))
    );
    let after = harness
        .storage
        .load_session(&resident_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::to_value(&after).unwrap(),
        serde_json::to_value(&before).unwrap()
    );
    assert_eq!(
        bamboo_agent_core::workspace_state::peek_workspace(&resident_id),
        runtime_before
    );
}

#[tokio::test]
async fn same_project_resident_reuse_persists_and_publishes_changed_workspace() {
    let harness = build_test_harness().await;
    let workspace_a = tempfile::tempdir().expect("workspace A");
    let workspace_b = tempfile::tempdir().expect("workspace B");
    let project = harness
        .project_store
        .create_with_bindings(
            "Shared Project",
            None,
            vec![
                bamboo_domain::WorkspaceBinding {
                    path: workspace_a.path().to_string_lossy().into_owned(),
                    label: None,
                    git_common_dir: None,
                },
                bamboo_domain::WorkspaceBinding {
                    path: workspace_b.path().to_string_lossy().into_owned(),
                    label: None,
                    git_common_dir: None,
                },
            ],
        )
        .expect("Project");
    let mut parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    parent.set_project_id_meta(project.id.to_string());
    parent.set_workspace_path_meta(workspace_a.path().to_string_lossy().into_owned());
    parent.workspace = Some(workspace_a.path().to_string_lossy().into_owned());
    harness.storage.save_session(&parent).await.unwrap();
    let context = |tool_call_id: &'static str| {
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id,
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx()
    };
    let args = |workspace: &std::path::Path, title: &str| {
        json!({
            "action": "create",
            "lifecycle": "resident",
            "name": "workspace-switcher",
            "title": title,
            "responsibility": "Inspect a Project workspace",
            "prompt": "Inspect the requested workspace.",
            "workspace": workspace,
            "auto_run": false
        })
    };

    let created = invoke_completed(
        &harness.tool,
        args(workspace_a.path(), "Workspace A"),
        context("resident-workspace-a"),
    )
    .await
    .expect("create resident");
    let created: serde_json::Value = serde_json::from_str(&created.result).unwrap();
    let resident_id = created["child_session_id"].as_str().unwrap().to_string();
    let initial = harness
        .storage
        .load_session(&resident_id)
        .await
        .unwrap()
        .unwrap();
    harness
        .adapter
        .session_store
        .save_session(&initial)
        .await
        .expect("index resident");

    let reused = invoke_completed(
        &harness.tool,
        args(workspace_b.path(), "Workspace B"),
        context("resident-workspace-b"),
    )
    .await
    .expect("reuse resident");
    let reused: serde_json::Value = serde_json::from_str(&reused.result).unwrap();
    assert_eq!(reused["child_session_id"], resident_id);
    assert_eq!(reused["reused"], true);

    let child = harness
        .storage
        .load_session(&resident_id)
        .await
        .unwrap()
        .unwrap();
    let workspace_b = workspace_b.path().canonicalize().unwrap();
    let workspace_b_display = bamboo_config::paths::path_to_display_string(&workspace_b);
    assert_eq!(
        child.workspace.as_deref(),
        Some(workspace_b_display.as_str())
    );
    assert_eq!(
        child.workspace_path_meta().as_deref(),
        Some(workspace_b_display.as_str())
    );
    assert_eq!(
        bamboo_agent_core::workspace_state::peek_workspace(&resident_id).as_deref(),
        Some(workspace_b.as_path())
    );
    assert_eq!(
        bamboo_engine::project_context::ProjectContextResolver::project_id_from_session(&child)
            .as_ref(),
        Some(&project.id)
    );
}

#[tokio::test]
async fn resident_reuse_publication_uses_the_validating_instance_workspace_root() {
    let instance_root = tempfile::tempdir().expect("instance workspace root");
    let canonical_instance_root = instance_root
        .path()
        .canonicalize()
        .expect("canonical instance workspace root");
    let resolver = bamboo_agent_core::workspace_state::WorkspaceResolver::new(|| None, {
        let root = canonical_instance_root.clone();
        move || bamboo_agent_core::workspace_state::WorkspaceRootConfig {
            root: root.clone(),
            confine: true,
        }
    });
    let harness = build_test_harness_with_options(None, Some(resolver.clone())).await;
    let workspace_a = canonical_instance_root.join("workspace-a");
    std::fs::create_dir_all(&workspace_a).expect("workspace A");
    let workspace_b = tempfile::tempdir().expect("foreign workspace B");
    let context = |tool_call_id: &'static str| {
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id,
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx()
    };
    let args = |workspace: &std::path::Path, title: &str| {
        json!({
            "action": "create",
            "lifecycle": "resident",
            "name": "instance-confined-resident",
            "title": title,
            "responsibility": "Inspect a confined workspace",
            "prompt": "Inspect the requested workspace.",
            "workspace": workspace,
            "auto_run": false
        })
    };

    let created = invoke_completed(
        &harness.tool,
        args(&workspace_a, "Workspace A"),
        context("instance-resident-create"),
    )
    .await
    .expect("create instance-confined resident");
    let created: serde_json::Value = serde_json::from_str(&created.result).unwrap();
    let resident_id = created["child_session_id"].as_str().unwrap().to_string();
    let initial = harness
        .storage
        .load_session(&resident_id)
        .await
        .unwrap()
        .unwrap();
    harness
        .adapter
        .session_store
        .save_session(&initial)
        .await
        .expect("index resident");

    let reused = invoke_completed(
        &harness.tool,
        args(workspace_b.path(), "Workspace B"),
        context("instance-resident-reuse"),
    )
    .await
    .expect("reuse instance-confined resident");
    let reused: serde_json::Value = serde_json::from_str(&reused.result).unwrap();
    assert_eq!(reused["child_session_id"], resident_id);
    assert_eq!(reused["reused"], true);

    let canonical_workspace_b = workspace_b.path().canonicalize().unwrap();
    let expected = resolver.preview_workspace_path(canonical_workspace_b);
    let expected_display = bamboo_config::paths::path_to_display_string(&expected);
    let child = harness
        .storage
        .load_session(&resident_id)
        .await
        .unwrap()
        .unwrap();
    assert!(expected.starts_with(&canonical_instance_root));
    assert!(
        expected.is_dir(),
        "resident reuse must materialize the instance resolver's relocated target"
    );
    assert_eq!(child.workspace.as_deref(), Some(expected_display.as_str()));
    assert_eq!(
        child.workspace_path_meta().as_deref(),
        Some(expected_display.as_str())
    );
    assert_eq!(
        bamboo_agent_core::workspace_state::peek_workspace(&resident_id).as_deref(),
        Some(expected.as_path())
    );
}

#[tokio::test]
async fn backward_compat_legacy_subagent_call_without_action_defaults_to_create() {
    let harness = build_test_harness().await;

    let result = invoke_completed(
        &harness.tool,
        json!({
            "title": "Legacy Child",
            "responsibility": "Test backward compat",
            "prompt": "Do something",
            "subagent_type": "general-purpose",
            "workspace": harness.workspace_path.to_string_lossy()
        }),
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id: "tool_call_legacy",
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx(),
    )
    .await
    .expect("legacy SubAgent call without action should default to create");

    assert!(result.success);
    let parsed: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    assert!(parsed.get("child_session_id").is_some());
}

// -----------------------------------------------------------------------
// Management action tests for the unified SubAgent tool
// -----------------------------------------------------------------------

#[tokio::test]
async fn direct_update_uses_the_canonical_complete_assignment_frame() {
    let harness = build_test_harness().await;
    let task_brief = "Updated complete brief.\nAcceptance: retain both lines.";
    let mut seeded_child = harness
        .storage
        .load_session(&harness.child_session_id)
        .await
        .unwrap()
        .expect("seed child");
    seeded_child.metadata.insert(
        "responsibility".to_string(),
        "Inspect the existing path".to_string(),
    );
    seeded_child
        .metadata
        .insert("subagent_type".to_string(), "reviewer".to_string());
    seeded_child.metadata.insert(
        "assignment_prompt".to_string(),
        "Original complete brief.".to_string(),
    );
    harness.storage.save_session(&seeded_child).await.unwrap();

    let result = invoke_completed(
        &harness.tool,
        json!({
            "action": "update",
            "child_session_id": harness.child_session_id,
            "prompt": task_brief,
            "reset_after_update": true,
            "auto_run": false
        }),
        subagent_test_ctx(&harness.parent_session_id, "direct-update-contract"),
    )
    .await
    .expect("direct child update");
    let payload: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    assert_eq!(payload["messages_removed"], 1);

    let child = harness
        .storage
        .load_session(&harness.child_session_id)
        .await
        .unwrap()
        .expect("updated child");
    assert_eq!(
        child.messages.last().unwrap().content,
        child_session::format_child_assignment(
            "Child session",
            "Inspect the existing path",
            "reviewer",
            task_brief,
        )
    );
    assert_eq!(child.messages.len(), 2);
    assert!(!child
        .messages
        .iter()
        .any(|message| matches!(message.role, Role::Assistant)));
    assert_eq!(
        child.metadata.get("assignment_prompt").map(String::as_str),
        Some(task_brief)
    );
}

#[tokio::test]
async fn send_message_appends_follow_up_without_replacing_history() {
    let harness = build_test_harness_with_storage(None, None, true).await;
    let raw_message = "\n  continue with the failing parser path  \n";

    let result = invoke_completed(
        &harness.tool,
        json!({
            "action": "send_message",
            "child_session_id": harness.child_session_id,
            "message": raw_message,
            "auto_run": false
        }),
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id: "tool_call_send_message",
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx(),
    )
    .await
    .expect("send_message should succeed");

    let payload: serde_json::Value =
        serde_json::from_str(&result.result).expect("tool result should be JSON");
    assert_eq!(payload["status"], "pending");

    let child = harness
        .storage
        .load_session(&harness.child_session_id)
        .await
        .unwrap()
        .expect("child session should exist");
    assert_eq!(child.messages.len(), 4);
    assert!(matches!(child.messages[2].role, Role::Assistant));
    assert!(matches!(child.messages[3].role, Role::User));
    assert_eq!(child.messages[3].content, raw_message);
    assert!(!child.messages[3]
        .content
        .contains("Delegated child assignment"));
    assert!(!child.messages[3]
        .content
        .contains(child_session::SUBAGENT_DELEGATION_CONTRACT_VERSION));
    assert_eq!(
        child.metadata.get("last_run_status").map(String::as_str),
        Some("pending")
    );
    let backlog = harness
        .session_inbox
        .inspect(&harness.child_session_id)
        .await
        .unwrap();
    assert_eq!(
        backlog.pending + backlog.claimed,
        0,
        "auto_run=false on an idle child must remain a draft and not activate"
    );
    assert_eq!(harness.activation.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn update_rejects_active_assignment_but_allows_transcript_safe_title() {
    let harness = build_test_harness().await;
    let mut active = harness
        .storage
        .load_session(&harness.child_session_id)
        .await
        .unwrap()
        .unwrap();
    active.set_last_run_status("running");
    harness.storage.save_session(&active).await.unwrap();
    let original_messages = serde_json::to_value(&active.messages).unwrap();
    let mut runner = AgentRunner::new();
    runner.status = AgentStatus::Running;
    harness
        .agent_runners
        .write()
        .await
        .insert(active.id.clone(), runner);

    let rejected = invoke_completed(
        &harness.tool,
        json!({
            "action": "update",
            "child_session_id": harness.child_session_id,
            "prompt": "replace the task",
            "auto_run": false,
        }),
        subagent_test_ctx(&harness.parent_session_id, "active-assignment-update"),
    )
    .await
    .expect_err("active assignment replacement must fail");
    assert!(
        rejected.to_string().contains("send_message"),
        "error must tell the parent how to steer the live child: {rejected}"
    );

    invoke_completed(
        &harness.tool,
        json!({
            "action": "update",
            "child_session_id": harness.child_session_id,
            "title": "Current analysis",
            "auto_run": false,
        }),
        subagent_test_ctx(&harness.parent_session_id, "active-title-update"),
    )
    .await
    .expect("title-only update is safe while running");
    let saved = harness
        .storage
        .load_session(&harness.child_session_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.title, "Current analysis");
    assert_eq!(saved.title_version, active.title_version + 1);
    assert_eq!(saved.metadata_version, active.metadata_version + 1);
    assert_eq!(
        serde_json::to_value(&saved.messages).unwrap(),
        original_messages
    );
    assert_eq!(saved.last_run_status().as_deref(), Some("running"));
}

#[tokio::test]
async fn title_update_and_draft_append_preserve_both_changes() {
    let harness = build_test_harness().await;
    let parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();

    let update = child_session::update_child_action(
        harness.adapter.as_ref(),
        &parent.id,
        harness.child_session_id.clone(),
        Some("Renamed draft".into()),
        None,
        None,
        None,
        None,
        None,
        None,
        false,
    );
    let append = child_session::send_message_to_child_action(
        harness.adapter.as_ref(),
        &parent,
        harness.child_session_id.clone(),
        "Keep this follow-up".into(),
        Some(false),
        None,
        None,
        false,
    );
    let (updated, appended) = tokio::join!(update, append);
    updated.expect("title update");
    appended.expect("draft append");

    let saved = harness
        .storage
        .load_session(&harness.child_session_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.title, "Renamed draft");
    assert!(saved
        .messages
        .iter()
        .any(|message| message.content == "Keep this follow-up"));
    assert_eq!(saved.messages.len(), 4);
}

#[tokio::test]
async fn queued_child_update_waits_for_launch_fence_and_rejects_assignment_change() {
    let harness = build_test_harness().await;
    let mut queued = harness
        .storage
        .load_session(&harness.child_session_id)
        .await
        .unwrap()
        .unwrap();
    queued.set_last_run_status("pending");
    assert_eq!(queued.advance_child_launch_generation(), Some(1));
    queued.mark_child_auto_run_launch_intent();
    harness.storage.save_session(&queued).await.unwrap();
    let original_messages = serde_json::to_value(&queued.messages).unwrap();

    let launch_guard = harness
        .adapter
        .scheduler
        .acquire()
        .unwrap()
        .lock_child_launch(&harness.child_session_id)
        .await;
    let mut update = Box::pin(child_session::update_child_action(
        harness.adapter.as_ref(),
        &harness.parent_session_id,
        harness.child_session_id.clone(),
        None,
        None,
        Some("replace queued assignment".into()),
        None,
        None,
        None,
        None,
        false,
    ));
    assert!(matches!(
        futures::poll!(update.as_mut()),
        std::task::Poll::Pending
    ));
    drop(launch_guard);
    let error = update
        .await
        .expect_err("queued generation must reject update");
    assert!(error.to_string().contains("send_message"));

    child_session::update_child_action(
        harness.adapter.as_ref(),
        &harness.parent_session_id,
        harness.child_session_id.clone(),
        Some("Queued analysis".into()),
        None,
        None,
        None,
        None,
        None,
        None,
        false,
    )
    .await
    .expect("title-only metadata edit must remain available");
    let saved = harness
        .storage
        .load_session(&harness.child_session_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.title, "Queued analysis");
    assert_eq!(saved.recoverable_child_launch_generation(), Some(1));
    assert_eq!(
        serde_json::to_value(&saved.messages).unwrap(),
        original_messages
    );
}

#[tokio::test]
async fn send_message_blank_unknown_child_preserves_not_found_priority() {
    let harness = build_test_harness().await;
    let unknown_child_id = Uuid::new_v4().to_string();

    let error = invoke_completed(
        &harness.tool,
        json!({
            "action": "send_message",
            "child_session_id": unknown_child_id,
            "message": " \n\t  ",
            "auto_run": false,
            "interrupt_running": true
        }),
        subagent_test_ctx(&harness.parent_session_id, "blank-unknown-child"),
    )
    .await
    .expect_err("unknown child must win over blank-message validation");

    assert!(matches!(error, ToolError::Execution(message)
            if message.contains("session not found") && message.contains(&unknown_child_id)));
    assert_eq!(harness.activation.calls.load(Ordering::SeqCst), 0);
    assert!(!harness
        .agent_runners
        .read()
        .await
        .contains_key(&unknown_child_id));
}

#[tokio::test]
async fn send_message_rejects_whitespace_only_without_mutating_the_child() {
    let harness = build_test_harness().await;
    let before = harness
        .storage
        .load_session(&harness.child_session_id)
        .await
        .unwrap()
        .expect("child before invalid message");

    let error = invoke_completed(
        &harness.tool,
        json!({
            "action": "send_message",
            "child_session_id": harness.child_session_id,
            "message": " \n\t  ",
            "auto_run": false
        }),
        subagent_test_ctx(&harness.parent_session_id, "whitespace-only-message"),
    )
    .await
    .expect_err("whitespace-only message must fail");
    assert!(
        matches!(error, ToolError::InvalidArguments(message) if message.contains("message must be non-empty"))
    );

    let after = harness
        .storage
        .load_session(&harness.child_session_id)
        .await
        .unwrap()
        .expect("child after invalid message");
    assert_eq!(
        serde_json::to_value(after.messages).unwrap(),
        serde_json::to_value(before.messages).unwrap()
    );
    assert_eq!(after.metadata, before.metadata);
}

#[tokio::test]
async fn send_message_queues_on_running_child_without_interrupt() {
    let harness = build_test_harness().await;
    let raw_message = "  continue\nwith exact whitespace  \n";
    let run_id = {
        let mut runners = harness.agent_runners.write().await;
        let mut runner = AgentRunner::new();
        runner.status = AgentStatus::Running;
        let run_id = runner.run_id.clone();
        runners.insert(harness.child_session_id.clone(), runner);
        run_id
    };
    // The production execution core publishes the same logical owner into the
    // activation router after reserving this exact shared runner slot.
    let _owner_registration = harness
        .activation_router
        .register_run(&harness.child_session_id, &run_id)
        .await
        .unwrap();

    let result = invoke_completed(
        &harness.tool,
        json!({
            "action": "send_message",
            "child_session_id": harness.child_session_id,
            "message": raw_message
        }),
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id: "tool_call_running",
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx(),
    )
    .await
    .expect("send_message should queue message on running child");

    assert!(result.success);
    let payload: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    assert_eq!(payload["status"], "message_delivered_live");
    assert_eq!(payload["auto_run"], false);
    assert_eq!(payload["message"], raw_message);
    assert!(!payload["message"]
        .as_str()
        .unwrap()
        .contains("Delegated child assignment"));
    assert!(!payload["message"]
        .as_str()
        .unwrap()
        .contains(child_session::SUBAGENT_DELEGATION_CONTRACT_VERSION));

    let child = harness
        .storage
        .load_session(&harness.child_session_id)
        .await
        .unwrap()
        .expect("child session should exist");
    // The running snapshot is untouched. The typed envelope lives in the
    // canonical durable SessionInbox and the active owner is notified once.
    assert_eq!(child.messages.len(), 3);
    assert!(!child.has_pending_injected_messages());
    assert_eq!(harness.activation.calls.load(Ordering::SeqCst), 1);
    let claims = harness
        .session_inbox
        .claim(&harness.child_session_id, 1)
        .await
        .expect("typed SessionInbox claim");
    assert_eq!(claims.len(), 1);
    let envelope = &claims[0].envelope;
    assert_eq!(envelope.target_session_id, harness.child_session_id);
    assert_eq!(
        envelope.source,
        bamboo_domain::SessionMessageSource::Session {
            session_id: harness.parent_session_id.clone()
        }
    );
    assert_eq!(
        envelope.kind,
        bamboo_domain::SessionMessageKind::PeerMessage
    );
    assert_eq!(
        envelope.body.clone(),
        bamboo_domain::SessionMessageBody::Content(bamboo_domain::SessionMessageContent::text(
            raw_message
        ))
    );
}

#[tokio::test]
async fn send_message_can_interrupt_running_child() {
    let harness = build_running_child_harness().await;
    let waiter = install_interruptible_child(&harness).await;

    let result = invoke_completed(
        &harness.tool,
        json!({
            "action": "send_message",
            "child_session_id": harness.child_session_id,
            "message": "continue from latest state",
            "auto_run": false,
            "interrupt_running": true
        }),
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id: "tool_call_interrupt_running",
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx(),
    )
    .await
    .expect("send_message should interrupt running child");

    tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("running Child cancellation must signal the waiter")
        .expect("waiter task should finish");

    let payload: serde_json::Value =
        serde_json::from_str(&result.result).expect("tool result should be JSON");
    assert_eq!(payload["status"], "pending");
    assert_eq!(payload["auto_run"], false);

    let child = harness
        .storage
        .load_session(&harness.child_session_id)
        .await
        .unwrap()
        .expect("child session should exist");
    assert!(matches!(
        child.messages.last().map(|m| &m.role),
        Some(Role::User)
    ));
    assert_eq!(
        child.messages.last().map(|m| m.content.as_str()),
        Some("continue from latest state")
    );
    assert_eq!(
        child.metadata.get("last_run_status").map(String::as_str),
        Some("pending")
    );
    let backlog = harness
        .session_inbox
        .inspect(&harness.child_session_id)
        .await
        .unwrap();
    assert_eq!(
        backlog.pending + backlog.claimed,
        0,
        "interrupt=true + auto_run=false must remain a draft and not activate"
    );
    assert_eq!(harness.activation.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn interrupt_running_cancel_before_stop_leaves_old_run_and_inbox_untouched() {
    let harness = build_test_harness().await;
    let cancel_token = {
        let mut runners = harness.agent_runners.write().await;
        let mut runner = AgentRunner::new();
        runner.status = AgentStatus::Running;
        let cancel_token = runner.cancel_token.clone();
        runners.insert(harness.child_session_id.clone(), runner);
        cancel_token
    };
    let journal = harness
        .adapter
        .session_store
        .lock_child_steering(&harness.child_session_id)
        .await
        .unwrap();
    let gate = bamboo_domain::AdmissionGate::default();
    let task = start_fixture_steering(
        &harness,
        "new task",
        "interrupt-before-stop",
        true,
        gate.clone(),
    )
    .await;
    gate.cancel_if_pending();
    drop(journal);
    let error = task.await.unwrap().unwrap_err();
    assert!(error
        .to_string()
        .contains("cancelled before child interruption"));
    assert!(!cancel_token.is_cancelled());
    assert!(harness
        .adapter
        .session_store
        .read_child_steering(&harness.child_session_id)
        .await
        .unwrap()
        .is_none());
    assert_eq!(harness.inbox_generation().await, 0);
}

#[tokio::test]
async fn interrupt_running_caller_cancel_after_stop_still_delivers_new_inbox_message() {
    use super::child_session_adapter::ChildSteeringTestBoundary;

    let harness = build_running_child_harness().await;
    let waiter = install_interruptible_child(&harness).await;
    let (entered, release) = harness
        .adapter
        .pause_child_steering_at(ChildSteeringTestBoundary::Stopped);
    let tool = Arc::new(SubAgentTool::new(
        harness.adapter.clone(),
        harness.adapter.clone(),
    ));
    let parent_id = harness.parent_session_id.clone();
    let child_id = harness.child_session_id.clone();
    let outer = tokio::spawn(async move {
        invoke_completed(
            &tool,
            json!({
                "action": "send_message",
                "child_session_id": child_id,
                "message": "deliver after stop",
                "interrupt_running": true,
            }),
            subagent_test_ctx(&parent_id, "interrupt-after-stop-cancel"),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("old run must stop before caller cancellation");
    outer.abort();
    assert!(outer.await.unwrap_err().is_cancelled());
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("running Child cancellation must signal the waiter")
        .expect("waiter task should finish");

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let backlog = harness
                .session_inbox
                .inspect(&harness.child_session_id)
                .await
                .unwrap();
            if backlog.pending + backlog.claimed == 1
                && harness.activation.calls.load(Ordering::SeqCst) == 1
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("detached owner must deliver after stopping the old run");
    assert_eq!(harness.activation.calls.load(Ordering::SeqCst), 1);
}

async fn install_interruptible_child(harness: &TestHarness) -> tokio::task::JoinHandle<()> {
    install_interruptible_child_with_actor(harness, false).await
}

async fn install_interruptible_child_with_actor(
    harness: &TestHarness,
    native: bool,
) -> tokio::task::JoinHandle<()> {
    use bamboo_domain::{ActorActivationClaim, ActorActivationFinish, ActorDirectoryPort};

    let mut child = harness.child().await;
    child.set_last_run_status("running");
    harness.storage.save_session(&child).await.unwrap();
    let mut runner = AgentRunner::new();
    let actor_store = harness.adapter.session_store.clone();
    let fence = if native {
        let now = chrono::Utc::now();
        let activation = actor_store
            .claim_activation(&ActorActivationClaim {
                actor_id: child.id.clone(),
                run_id: runner.run_id.clone(),
                lease_owner: "test-child-owner".into(),
                lease_expires_at: now + chrono::Duration::minutes(2),
                inbox_generation: 0,
                placement_ref: None,
                now,
            })
            .await
            .unwrap();
        let fence = activation.fence();
        actor_store.start_activation(&fence, now).await.unwrap();
        Some(fence)
    } else {
        None
    };
    runner.status = AgentStatus::Running;
    let cancel = runner.cancel_token.clone();
    harness
        .agent_runners
        .write()
        .await
        .insert(child.id.clone(), runner);
    let store = harness.storage.clone();
    let runners = harness.agent_runners.clone();
    let child_id = harness.child_session_id.clone();
    tokio::spawn(async move {
        cancel.cancelled().await;
        let mut child = store.load_session(&child_id).await.unwrap().unwrap();
        child.set_last_run_status("cancelled");
        store.save_session(&child).await.unwrap();
        if let Some(fence) = fence {
            actor_store
                .finish_activation(&fence, chrono::Utc::now(), ActorActivationFinish::Cancelled)
                .await
                .unwrap();
        }
        runners.write().await.get_mut(&child_id).unwrap().status = AgentStatus::Cancelled;
    })
}

async fn start_fixture_steering(
    harness: &TestHarness,
    message: &'static str,
    call_id: &'static str,
    auto_run: bool,
    gate: bamboo_domain::AdmissionGate,
) -> tokio::task::JoinHandle<Result<serde_json::Value, ChildSessionError>> {
    let adapter = harness.adapter.clone();
    let parent = harness.parent().await;
    let child_id = harness.child_session_id.clone();
    tokio::spawn(async move {
        child_session::send_message_to_child_action_with_gate(
            adapter.as_ref(),
            &parent,
            child_id,
            message.into(),
            Some(auto_run),
            Some(true),
            Some(call_id),
            auto_run,
            Some(&gate),
        )
        .await
    })
}

#[tokio::test]
async fn ticket_child_rejects_steering_before_admission_or_cancellation() {
    let harness = build_running_child_harness().await;
    let mut child = harness.child().await;
    child.metadata.insert(
        bamboo_engine::ticket_runtime::TICKET_DISPATCH_KEY.into(),
        "pending".into(),
    );
    child.metadata_version += 1;
    harness.storage.save_session(&child).await.unwrap();
    let stop = install_interruptible_child(&harness).await;
    for auto_run in [true, false] {
        let gate = bamboo_domain::AdmissionGate::default();
        let denied = start_fixture_steering(
            &harness,
            "outside the Ticket",
            "tracked-redirect",
            auto_run,
            gate.clone(),
        )
        .await
        .await
        .unwrap()
        .unwrap_err();
        assert!(denied.to_string().contains("tracked_work"), "{denied}");
        assert!(!gate.is_committed());
        assert!(!harness.agent_runners.read().await[&child.id]
            .cancel_token
            .is_cancelled());
        assert!(harness
            .adapter
            .session_store
            .read_child_steering(&child.id)
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            harness
                .session_inbox
                .inspect(&child.id)
                .await
                .unwrap()
                .pending,
            0
        );
    }
    stop.abort();
}

#[tokio::test]
async fn ticket_child_recovery_only_replays_an_already_published_draft() {
    use super::child_session_adapter::ChildSteeringTestBoundary::{Published, Stopped};
    use bamboo_domain::ChildSteeringPhase;

    for (boundary, auto_run) in [(Stopped, false), (Published, false), (Stopped, true)] {
        let harness = build_running_child_harness().await;
        let stop = install_interruptible_child(&harness).await;
        let (entered, release) = harness.adapter.pause_child_steering_at(boundary);
        let owner = start_fixture_steering(
            &harness,
            "legacy draft",
            "legacy-ticket-draft",
            auto_run,
            bamboo_domain::AdmissionGate::default(),
        )
        .await;
        tokio::time::timeout(Duration::from_secs(10), entered.notified())
            .await
            .unwrap();
        stop.await.unwrap();
        // Simulate a stale dispatch observation at the stop boundary.
        let mut child = harness.child().await;
        child.metadata.insert(
            bamboo_engine::ticket_runtime::TICKET_DISPATCH_KEY.into(),
            "pending".into(),
        );
        child.metadata_version += 1;
        harness.storage.save_session(&child).await.unwrap();
        if auto_run {
            release.notify_one();
            let result = owner.await.unwrap().unwrap();
            assert_eq!(result["reason"], "target_changed");
            assert_eq!(
                harness
                    .session_inbox
                    .inspect(&child.id)
                    .await
                    .unwrap()
                    .pending,
                0
            );
        } else {
            owner.abort();
            assert!(owner.await.unwrap_err().is_cancelled());
            harness.adapter.reconcile_child_steering().await.unwrap();
        }
        let record = harness
            .adapter
            .session_store
            .read_child_steering(&child.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            matches!(record.phase, ChildSteeringPhase::Delivered { .. }),
            boundary == Published
        );
        assert!(!record.phase.is_pending());
        let saved = harness.child().await;
        assert_eq!(
            saved
                .messages
                .iter()
                .filter(|message| message.id == record.key.draft_message_id())
                .count(),
            usize::from(boundary == Published)
        );
    }
}

async fn recover_child_steering_at_boundary(
    auto_run: bool,
    boundary: super::child_session_adapter::ChildSteeringTestBoundary,
    fail_draft_main: bool,
) {
    use super::child_session_adapter::ChildSteeringTestBoundary;
    use bamboo_domain::ChildSteeringPhase;

    let old = build_running_child_harness().await;
    let data_dir = old.workspace_path.parent().unwrap().to_path_buf();
    if boundary == ChildSteeringTestBoundary::InboxAdmitted {
        old.activation
            .force_disposition(SessionActivationDisposition::ActivationReserved);
    }
    let stop = install_interruptible_child_with_actor(&old, !auto_run).await;
    let (entered, release) = old.adapter.pause_child_steering_at(boundary);
    let gate = bamboo_domain::AdmissionGate::default();
    let owner = start_fixture_steering(
        &old,
        "follow-up after process loss",
        "restart-child-steering",
        auto_run,
        gate.clone(),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(10), entered.notified())
        .await
        .expect("steering reached the selected durable boundary");
    stop.await.unwrap();
    assert!(gate.is_committed());
    let record = old
        .adapter
        .session_store
        .read_child_steering(&old.child_session_id)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(record.phase, ChildSteeringPhase::Stopped { .. }));
    assert_eq!(record.predecessor_actor.is_some(), !auto_run);
    let original_wait = if boundary == ChildSteeringTestBoundary::InboxAdmitted {
        let waits = old.provisional_waits().await;
        let original = &waits[0];
        assert!(!original.cleanup_pending);
        Some(original.clone())
    } else {
        None
    };
    if fail_draft_main {
        old.adapter
            .session_store
            .interrupt_full_save_at_main_for_test(&old.child_session_id, false);
        release.notify_one();
        let error = owner.await.unwrap().unwrap_err();
        assert!(error
            .to_string()
            .contains("injected full save interruption at Main"));
        let partial = old.child().await;
        assert_eq!(
            partial.child_launch_generation(),
            record.predecessor_generation + 1
        );
        assert!(partial
            .messages
            .iter()
            .all(|message| message.id != record.key.draft_message_id()));
    } else {
        owner.abort();
        assert!(owner.await.unwrap_err().is_cancelled());
    }
    drop(old);

    let cold = assemble_test_harness(data_dir, None, None, true, None, None).await;
    assert!(cold.agent_runners.read().await.is_empty());
    if original_wait.is_some() {
        // A successor can already own the Child. The exact Inbox receipt is
        // still visible, but replay cannot conclude that the original wait
        // was unreserved or reactivate the input.
        let mut child = cold.child().await;
        child.advance_child_launch_generation().unwrap();
        child.set_last_run_status("pending");
        cold.storage.save_session(&child).await.unwrap();
    }
    cold.adapter.reconcile_child_steering().await.unwrap();
    cold.adapter.reconcile_child_steering().await.unwrap();
    let replay = invoke_completed(
        &cold.tool,
        cold.steering_args("follow-up after process loss", auto_run),
        subagent_test_ctx(&cold.parent_session_id, "restart-child-steering"),
    )
    .await
    .unwrap();
    let replay: serde_json::Value = serde_json::from_str(&replay.result).unwrap();
    assert_eq!(replay["replayed"], true);
    assert_eq!(replay["operation_id"], record.key.operation_id());
    assert_eq!(replay["parent_wait_registered"], false);
    let generation = cold.inbox_generation().await;
    if auto_run {
        assert_eq!(generation, 1);
        assert!(replay["message_id"].as_str().is_some());
        let calls = cold.activation.calls.load(Ordering::SeqCst);
        if boundary == ChildSteeringTestBoundary::Stopped {
            assert_eq!(calls, 1);
        } else if let Some(original) = original_wait {
            assert_eq!(calls, 0);
            assert_eq!(cold.provisional_waits().await, vec![original]);
        } else {
            assert!(calls <= 1);
        }
    } else {
        let saved = cold.child().await;
        assert_eq!(generation, 0);
        assert_eq!(cold.activation.calls.load(Ordering::SeqCst), 0);
        assert_eq!(saved.last_run_status().as_deref(), Some("pending"));
        assert_eq!(
            saved.child_launch_generation(),
            record.predecessor_generation + 1
        );
        assert!(saved.recoverable_child_launch_generation().is_none());
        assert_eq!(
            saved
                .messages
                .iter()
                .filter(|message| {
                    message.role == Role::User && message.content == "follow-up after process loss"
                })
                .count(),
            1
        );
        assert_eq!(
            saved.messages.last().unwrap().id,
            record.key.draft_message_id()
        );
    }
    let mismatched = invoke_completed(
        &cold.tool,
        cold.steering_args("a different follow-up", auto_run),
        subagent_test_ctx(&cold.parent_session_id, "restart-child-steering"),
    )
    .await
    .unwrap_err();
    assert!(mismatched
        .to_string()
        .contains("already used with different input"));
}

#[tokio::test]
async fn child_steering_restart_after_stop_recovers_inbox_and_draft_once() {
    use super::child_session_adapter::ChildSteeringTestBoundary;
    for auto_run in [false, true] {
        recover_child_steering_at_boundary(auto_run, ChildSteeringTestBoundary::Stopped, false)
            .await;
    }
}

#[tokio::test]
async fn child_steering_restart_after_publication_reuses_the_original_receipt() {
    use super::child_session_adapter::ChildSteeringTestBoundary;
    for auto_run in [false, true] {
        recover_child_steering_at_boundary(auto_run, ChildSteeringTestBoundary::Published, false)
            .await;
    }
}

#[tokio::test]
async fn child_steering_replay_preserves_an_unconfirmed_parent_wait_after_inbox_admission() {
    use super::child_session_adapter::ChildSteeringTestBoundary;
    recover_child_steering_at_boundary(true, ChildSteeringTestBoundary::InboxAdmitted, false).await;
}

#[tokio::test]
async fn child_steering_draft_recovers_when_only_its_runtime_generation_was_saved() {
    use super::child_session_adapter::ChildSteeringTestBoundary;
    recover_child_steering_at_boundary(false, ChildSteeringTestBoundary::Stopped, true).await;
}

#[tokio::test]
async fn child_steering_draft_cannot_overwrite_an_independent_host_save() {
    use super::child_session_adapter::ChildSteeringTestBoundary;

    let harness = build_running_child_harness().await;
    let stop = install_interruptible_child(&harness).await;
    let (stopped, continue_steering) = harness
        .adapter
        .pause_child_steering_at(ChildSteeringTestBoundary::Stopped);
    let owner = start_fixture_steering(
        &harness,
        "stale draft",
        "cross-host-draft",
        false,
        bamboo_domain::AdmissionGate::default(),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(10), stopped.notified())
        .await
        .unwrap();
    stop.await.unwrap();

    let store = &harness.adapter.session_store;
    let independent = SessionStoreV2::new(store.bamboo_home_dir().to_path_buf())
        .await
        .unwrap();
    let mut successor = harness.child().await;
    successor.add_message(Message::user("newer Host draft"));
    successor.set_last_run_status("pending");
    successor.advance_child_launch_generation().unwrap();
    let (writing, finish_save) =
        independent.pause_full_save_before_filesystem_commit_for_test(&successor.id);
    let pending_save = tokio::spawn(async move { independent.save_session(&successor).await });
    tokio::time::timeout(Duration::from_secs(10), writing.wait())
        .await
        .unwrap();
    continue_steering.notify_one();
    tokio::time::timeout(Duration::from_secs(10), async {
        while store.persistence_metrics().waiting_saves == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("steering must contend on the physical Session writer");
    finish_save.wait().await;
    pending_save.await.unwrap().unwrap();

    let result = owner.await.unwrap().unwrap();
    assert_eq!(result["status"], "steering_failed");
    assert_eq!(result["reason"], "target_changed");
    let saved = harness.child().await;
    assert_eq!(saved.messages.last().unwrap().content, "newer Host draft");
    assert!(saved
        .messages
        .iter()
        .all(|message| message.content != "stale draft"));
}

#[tokio::test]
async fn child_steering_cannot_publish_to_a_successor_generation() {
    use super::child_session_adapter::ChildSteeringTestBoundary;

    let harness = build_running_child_harness().await;
    let (record_target, mut activation_targets) = mpsc::unbounded_channel();
    harness
        .activation
        .target_observer
        .set(record_target)
        .unwrap();
    let stop = install_interruptible_child(&harness).await;
    let (entered, release) = harness
        .adapter
        .pause_child_steering_at(ChildSteeringTestBoundary::Stopped);
    let owner = start_fixture_steering(
        &harness,
        "must not reach a successor",
        "old-steering",
        true,
        bamboo_domain::AdmissionGate::default(),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(10), entered.notified())
        .await
        .unwrap();
    stop.await.unwrap();
    let stopped_generation = harness.child().await.child_launch_generation();
    // Use the normal tool path to admit a newer generation while the old
    // operation has a durable stop but has never published to the Inbox.
    invoke_completed(
        &harness.tool,
        json!({"action":"run", "child_session_id":harness.child_session_id, "reset_to_last_user":false}),
        subagent_test_ctx(&harness.parent_session_id, "independent-run"),
    ).await.unwrap();
    // Let the successor's legitimate Parent notification reach the shared
    // activation port while the old steering is still paused.
    let first_target =
        tokio::time::timeout(Duration::from_secs(10), activation_targets.recv()).await;
    release.notify_one();
    assert_eq!(
        first_target
            .expect("the successor must notify its parent on completion")
            .as_deref(),
        Some(harness.parent_session_id.as_str())
    );
    assert_eq!(
        harness.child().await.child_launch_generation(),
        stopped_generation + 1
    );
    let result = owner.await.unwrap().unwrap();
    assert_eq!(result["status"], "steering_failed");
    assert_eq!(result["reason"], "target_changed");
    assert_eq!(harness.inbox_generation().await, 0);
    while let Ok(target) = activation_targets.try_recv() {
        assert_ne!(
            target, harness.child_session_id,
            "stale steering activated the Child"
        );
    }
}

#[tokio::test]
async fn child_steering_distinguishes_reused_provider_call_ids() {
    use bamboo_agent_core::tools::{context::AssistantToolCallBatch, FunctionCall};

    let harness = build_running_child_harness().await;
    let args = harness.steering_args("same draft text in two calls", false);
    let call = ToolCall {
        id: "gemini_0".into(),
        tool_type: "function".into(),
        function: FunctionCall {
            name: "SubAgent".into(),
            arguments: args.to_string(),
        },
    };
    let mut operation_ids = Vec::new();
    for _ in 0..2 {
        let stop = install_interruptible_child(&harness).await;
        let mut parent = harness.parent().await;
        let mut assistant = Message::assistant("", None);
        assistant.tool_calls = Some(vec![call.clone()]);
        parent.add_message(assistant);
        harness.storage.save_session(&parent).await.unwrap();
        let batch = AssistantToolCallBatch::capture(&parent, std::slice::from_ref(&call), |name| {
            Some(name.into())
        })
        .unwrap();
        let result = AssistantToolCallBatch::scope(
            Some(batch),
            invoke_completed(
                &harness.tool,
                args.clone(),
                subagent_test_ctx(&parent.id, &call.id),
            ),
        )
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), stop)
            .await
            .unwrap()
            .unwrap();
        let result: serde_json::Value = serde_json::from_str(&result.result).unwrap();
        assert_eq!(result["status"], "pending");
        operation_ids.push(result["operation_id"].as_str().unwrap().to_owned());
    }
    assert_ne!(operation_ids[0], operation_ids[1]);
    let saved = harness.child().await;
    assert_eq!(
        saved
            .messages
            .iter()
            .filter(|message| message.content == "same draft text in two calls")
            .count(),
        2
    );
}

#[tokio::test]
async fn child_steering_restart_without_a_stop_proof_exposes_actionable_failure() {
    use bamboo_domain::{
        AdmissionCommit, AdmissionGate, ChildSteeringInput, ChildSteeringKey, ChildSteeringRecord,
    };

    let old = build_running_child_harness().await;
    let home = old.workspace_path.parent().unwrap().to_path_buf();
    let parent = old.parent().await;
    let child = old.child().await;
    let input = ChildSteeringInput {
        tool_call_id: "steering-with-uncertain-stop",
        message: "only after a confirmed stop",
        auto_run: true,
        wait_if_queued: true,
    };
    let record = ChildSteeringRecord::accept(
        ChildSteeringKey::capture(&parent, &child, input.tool_call_id).unwrap(),
        "the-original-running-child".into(),
        child.child_launch_generation(),
        None,
        input,
    )
    .unwrap();
    let journal = old
        .adapter
        .session_store
        .lock_child_steering(&child.id)
        .await
        .unwrap();
    assert_eq!(
        journal
            .admit(&record, &AdmissionGate::default())
            .await
            .unwrap(),
        AdmissionCommit::Committed(())
    );
    drop(journal);
    drop(old);

    let cold = assemble_test_harness(home, None, None, true, None, None).await;
    cold.adapter.reconcile_child_steering().await.unwrap();
    assert_eq!(cold.activation.calls.load(Ordering::SeqCst), 0);
    assert_eq!(cold.inbox_generation().await, 0);
    let status = child_session::get_child_action(cold.adapter.as_ref(), &parent.id, child.id)
        .await
        .unwrap();
    assert_eq!(status["steering"]["status"], "steering_failed");
    assert_eq!(status["steering"]["reason"], "stop_unconfirmed");
    assert_eq!(
        status["steering"]["operation_id"],
        record.key.operation_id()
    );
    assert!(status["steering"]["guidance"]
        .as_str()
        .unwrap()
        .contains("original Child run"));
}

#[tokio::test]
async fn send_message_can_queue_child_immediately() {
    let mut harness = build_test_harness().await;

    let result = invoke_completed(
        &harness.tool,
        json!({
            "action": "send_message",
            "child_session_id": harness.child_session_id,
            "message": "retry with a narrower scope"
        }),
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id: "tool_call_queue",
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx(),
    )
    .await
    .expect("send_message should queue the child");

    let payload: serde_json::Value =
        serde_json::from_str(&result.result).expect("tool result should be JSON");
    assert_eq!(payload["status"], "queued");
    assert_eq!(payload["auto_run"], true);
    assert_eq!(payload["inbox_generation"], 1);
    assert_eq!(harness.activation.calls.load(Ordering::SeqCst), 1);

    let started_event = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match harness.parent_rx.recv().await {
                Ok(AgentEvent::SubAgentStarted {
                    parent_session_id,
                    child_session_id,
                    ..
                }) => break (parent_session_id, child_session_id),
                Ok(_) => continue,
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => {
                    panic!("parent stream closed before start event")
                }
            }
        }
    })
    .await
    .expect("should receive SubAgentStarted event");

    assert_eq!(started_event.0, harness.parent_session_id);
    assert_eq!(started_event.1, harness.child_session_id);
    assert!(
        !harness
            .notification_service
            .try_begin_relay(&harness.child_session_id),
        "reserved idle SessionInbox activation should start the child relay"
    );
}

#[tokio::test]
async fn send_message_same_tool_call_retries_activation_without_duplicate_delivery() {
    let harness = build_test_harness().await;
    harness.activation.fail_next();

    let args = json!({
        "action": "send_message",
        "child_session_id": harness.child_session_id,
        "message": "retry the exact durable follow-up"
    });
    let context = || {
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id: "tool_call_activation_retry",
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx()
    };

    let first = invoke_completed(&harness.tool, args.clone(), context())
        .await
        .expect("durable delivery must be reported even when activation fails");
    let first_payload: serde_json::Value =
        serde_json::from_str(&first.result).expect("first tool result should be JSON");
    assert_eq!(first_payload["status"], "activation_pending");
    assert_eq!(first_payload["inbox_generation"], 1);
    assert!(first_payload.get("parent_wait_cleanup").is_none());
    let parent_after_pending = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        parent_after_pending
            .agent_runtime_state
            .as_ref()
            .and_then(|state| state.waiting_for_children.as_ref())
            .is_none(),
        "a durable message with failed activation must not leave an unsatisfiable parent wait"
    );
    assert_eq!(
        first_payload["activation_error"],
        "session activation failed: injected activation failure"
    );
    let message_id = first_payload["message_id"]
        .as_str()
        .expect("stable message id")
        .to_string();
    assert_eq!(harness.activation.calls.load(Ordering::SeqCst), 1);
    let first_backlog = harness
        .session_inbox
        .inspect(&harness.child_session_id)
        .await
        .expect("inspect first durable delivery");
    assert_eq!(first_backlog.pending + first_backlog.claimed, 1);
    assert_eq!(first_backlog.generation, 1);
    assert_eq!(first_backlog.activation_generation, 1);

    let second = invoke_completed(&harness.tool, args, context())
        .await
        .expect("same tool call/body must retry activation");
    let second_payload: serde_json::Value =
        serde_json::from_str(&second.result).expect("second tool result should be JSON");
    assert_eq!(second_payload["status"], "queued");
    assert_eq!(second_payload["inbox_generation"], 1);
    assert_eq!(second_payload["message_id"], message_id);
    assert_eq!(second_payload["activation_error"], serde_json::Value::Null);
    assert_eq!(harness.activation.calls.load(Ordering::SeqCst), 2);
    let second_backlog = harness
        .session_inbox
        .inspect(&harness.child_session_id)
        .await
        .expect("inspect idempotent retry");
    assert_eq!(second_backlog.generation, 1);
    assert_eq!(second_backlog.activation_generation, 1);
    let message_id =
        bamboo_domain::SessionMessageId::parse(message_id).expect("valid stable message id");
    let second_admitted = harness
        .session_inbox
        .was_admitted(&harness.child_session_id, &message_id)
        .await
        .expect("inspect exact admission receipt");
    assert!(
        (second_backlog.pending + second_backlog.claimed == 1 && !second_admitted)
            || (second_backlog.pending + second_backlog.claimed == 0 && second_admitted),
        "the real activation may still own the one durable claim or may have \
         permanently admitted it, but must not duplicate or lose it: \
         backlog={second_backlog:?}, admitted={second_admitted}"
    );

    let conflicting = invoke_completed(
        &harness.tool,
        json!({
            "action": "send_message",
            "child_session_id": harness.child_session_id,
            "message": "different follow-up under the same tool-call id"
        }),
        context(),
    )
    .await
    .expect_err("same tool-call id with different body must fail closed");
    assert!(
        conflicting
            .to_string()
            .contains("reused with different delivery semantics"),
        "unexpected error: {conflicting}"
    );
    assert_eq!(harness.activation.calls.load(Ordering::SeqCst), 2);
    let final_backlog = harness
        .session_inbox
        .inspect(&harness.child_session_id)
        .await
        .expect("inspect after conflicting retry");
    assert_eq!(final_backlog.generation, 1);
    let final_admitted = harness
        .session_inbox
        .was_admitted(&harness.child_session_id, &message_id)
        .await
        .expect("inspect exact admission receipt after conflict");
    assert!(
        (final_backlog.pending + final_backlog.claimed == 1 && !final_admitted)
            || (final_backlog.pending + final_backlog.claimed == 0 && final_admitted),
        "conflicting retry must neither duplicate nor lose the original \
         delivery: backlog={final_backlog:?}, admitted={final_admitted}"
    );
}

#[tokio::test]
async fn send_message_keeps_durable_receipt_when_parent_wait_cleanup_fails() {
    assert_wait_cleanup_failure_reports_delivery(false).await;
}

#[tokio::test]
async fn compact_chat_keeps_durable_receipt_when_parent_wait_cleanup_fails() {
    assert_wait_cleanup_failure_reports_delivery(true).await;
}

#[tokio::test]
async fn compact_chat_replays_delivery_without_changing_an_explicit_wait() {
    let harness = build_test_harness_with_hook(None, None, true, None, false).await;
    let parent = harness.parent().await;
    let mut child = harness.child().await;
    let mut sibling = Session::new_child_of("wait-sibling", &parent, "gpt-5", "Sibling work");
    child.set_last_run_status("pending");
    sibling.set_last_run_status("pending");
    harness.storage.save_session(&child).await.unwrap();
    harness.storage.save_session(&sibling).await.unwrap();

    let targets = [child.id.clone(), sibling.id.clone()];
    assert_eq!(
        harness
            .adapter
            .register_parent_wait_for_children_tagged(
                &parent.id,
                &targets,
                ChildWaitPolicy::Any,
                "explicit-any",
            )
            .await
            .unwrap(),
        2,
    );
    let before = harness
        .parent()
        .await
        .agent_runtime_state
        .unwrap()
        .waiting_for_children
        .unwrap();
    harness
        .activation
        .force_disposition(SessionActivationDisposition::ActivationReserved);
    let args = json!({"target": child.id, "message": "continue this assignment"});
    let context = || subagent_test_ctx(&parent.id, "compact-chat-during-explicit-wait");
    let mut delivery_id = None;
    for _ in 0..2 {
        let result = invoke_completed(&harness.tool, args.clone(), context())
            .await
            .unwrap();
        assert!(result.success);
        assert_ne!(
            result.display_preference.as_deref(),
            Some("runtime_control:waiting_for_children")
        );
        let receipt: serde_json::Value = serde_json::from_str(&result.result).unwrap();
        assert_eq!(receipt["actor_id"], child.id);
        assert_eq!(receipt["observed_status"], "queued");
        assert!(receipt.get("parent_wait_cleanup").is_none());
        let id = receipt["delivery_message_id"].as_str().unwrap();
        assert_eq!(
            delivery_id.get_or_insert_with(|| id.to_owned()).as_str(),
            id
        );
        assert_eq!(harness.inbox_generation().await, 1);
        assert_eq!(
            harness
                .parent()
                .await
                .agent_runtime_state
                .unwrap()
                .waiting_for_children,
            Some(before.clone()),
        );
    }
}

#[tokio::test]
async fn compact_chat_cannot_reconcile_an_unpublished_wait_with_a_reused_call_id() {
    let harness = build_test_harness_with_hook(None, None, true, None, false).await;
    let parent = harness.parent().await;
    let child = harness.child().await;
    let call_id = "provider-reused-this-call-id";
    let older_attempt = bamboo_domain::ChildDeliveryWaitAttempt::new(call_id, child.created_at);
    harness
        .adapter
        .arm_parent_delivery_wait(&parent, &child.id, &older_attempt)
        .await
        .unwrap();
    let before = harness
        .parent()
        .await
        .agent_runtime_state
        .unwrap()
        .waiting_for_children;
    assert!(before.is_some());
    assert_eq!(harness.inbox_generation().await, 0);
    harness
        .activation
        .force_disposition(SessionActivationDisposition::ActivationReserved);

    let args = json!({"target":child.id,"message":"A later, independent follow-up"});
    let mut delivery_id = None;
    for acknowledge in [false, true, false] {
        let result = invoke_completed(
            &harness.tool,
            args.clone(),
            subagent_test_ctx(&parent.id, call_id),
        )
        .await
        .unwrap();
        assert!(result.success);
        let receipt: serde_json::Value = serde_json::from_str(&result.result).unwrap();
        let id = receipt["delivery_message_id"].as_str().unwrap();
        assert_eq!(
            delivery_id.get_or_insert_with(|| id.to_owned()).as_str(),
            id
        );
        assert_eq!(harness.inbox_generation().await, 1);
        assert_eq!(
            harness
                .parent()
                .await
                .agent_runtime_state
                .unwrap()
                .waiting_for_children,
            before,
        );

        if acknowledge {
            let claims = harness.session_inbox.claim(&child.id, 1).await.unwrap();
            assert_eq!(claims.len(), 1);
            assert_eq!(claims[0].envelope.id.as_str(), id);
            harness
                .session_inbox
                .ack(&child.id, &claims[0])
                .await
                .unwrap();
        }
    }
}

#[tokio::test]
async fn compact_retry_of_a_legacy_receipt_keeps_an_unconfirmed_wait() {
    let harness = build_test_harness_with_hook(None, None, true, None, false).await;
    let parent = harness.parent().await;
    let child = harness.child().await;
    let call_id = "reused-legacy-call-id";
    let message = "Original live delivery";
    harness
        .activation
        .force_disposition(SessionActivationDisposition::ActiveNotified);
    harness
        .adapter
        .send_session_message(&parent.id, &child.id, message, Some(call_id))
        .await
        .unwrap();
    let later = bamboo_domain::ChildDeliveryWaitAttempt::new(call_id, child.created_at);
    harness
        .adapter
        .arm_parent_delivery_wait(&parent, &child.id, &later)
        .await
        .unwrap();
    let before = harness
        .parent()
        .await
        .agent_runtime_state
        .unwrap()
        .waiting_for_children;

    let result = invoke_completed(
        &harness.tool,
        json!({"target":child.id,"message":message}),
        subagent_test_ctx(&parent.id, call_id),
    )
    .await
    .unwrap();
    assert!(result.success);
    let receipt: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    assert_eq!(
        receipt["parent_wait_cleanup"]["code"],
        "previous_delivery_wait_unconfirmed"
    );
    assert_eq!(harness.inbox_generation().await, 1);
    assert_eq!(
        harness
            .parent()
            .await
            .agent_runtime_state
            .unwrap()
            .waiting_for_children,
        before,
    );
}

async fn assert_wait_cleanup_failure_reports_delivery(compact: bool) {
    const TOOL_CALL_ID: &str = "delivery-with-wait-failure";
    const MESSAGE: &str = "Deliver this follow-up once";
    let harness = build_test_harness_with_hook(None, None, true, None, false).await;
    let port = Arc::new(WaitOrderPort::new(
        harness.adapter.clone(),
        harness.storage.clone(),
    ));
    let tool = SubAgentTool::new(port.clone(), harness.adapter.clone());
    let context = || subagent_test_ctx(&harness.parent_session_id, TOOL_CALL_ID);
    let legacy_args = json!({
        "action":"send_message",
        "child_session_id":harness.child_session_id,
        "message":MESSAGE
    });
    if compact {
        // Run the old path through a failed activation and let its known
        // rollback marker survive a failed compensation.
        harness.activation.fail_next();
        port.fail_wait_rollback.store(true, Ordering::SeqCst);
        let original = invoke_completed(&tool, legacy_args.clone(), context())
            .await
            .unwrap();
        let original: serde_json::Value = serde_json::from_str(&original.result).unwrap();
        assert_eq!(original["status"], "activation_pending");
        assert_eq!(
            original["parent_wait_cleanup"]["code"],
            "parent_wait_rollback_failed"
        );
    }
    port.fail_wait_rollback.store(true, Ordering::SeqCst);
    harness.activation.fail_next();
    let (args, status_field, id_field) = if compact {
        (
            json!({"intent":"chat","target":harness.child_session_id,"message":MESSAGE}),
            "observed_status",
            "delivery_message_id",
        )
    } else {
        (legacy_args, "status", "message_id")
    };
    let first = invoke_completed(&tool, args.clone(), context())
        .await
        .expect("report the committed delivery when parent wait cleanup fails");
    assert!(first.success);
    let first: serde_json::Value = serde_json::from_str(&first.result).unwrap();
    assert_eq!(first[status_field], "activation_pending");
    if compact {
        assert_eq!(first["actor_id"], harness.child_session_id);
        assert!(first.get("activation_error").is_none());
    } else {
        assert_eq!(
            first["activation_error"],
            "session activation failed: injected activation failure"
        );
    }
    assert_eq!(first["inbox_generation"], 1);
    assert_eq!(
        first["parent_wait_cleanup"],
        json!({"status":"unconfirmed","code":"parent_wait_rollback_failed"})
    );
    let message_id = bamboo_domain::SessionMessageId::stable(
        "subagent_send_message",
        &json!({
            "source_session_id":harness.parent_session_id,
            "target_session_id":harness.child_session_id,
            "tool_call_id":TOOL_CALL_ID
        }),
    );
    assert_eq!(first[id_field], message_id.as_str());
    let backlog = harness
        .session_inbox
        .inspect(&harness.child_session_id)
        .await
        .unwrap();
    assert_eq!(backlog.generation, 1);
    assert_eq!(backlog.pending + backlog.claimed, 1);
    assert_eq!(backlog.activation_generation, 1);
    assert!(!harness
        .session_inbox
        .was_admitted(&harness.child_session_id, &message_id)
        .await
        .unwrap());
    assert!(!port.fail_wait_rollback.load(Ordering::SeqCst));
    let parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        parent
            .agent_runtime_state
            .unwrap()
            .waiting_for_children
            .unwrap()
            .child_session_ids,
        vec![harness.child_session_id.clone()]
    );

    if compact {
        let claims = harness
            .session_inbox
            .claim(&harness.child_session_id, 1)
            .await
            .unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].envelope.id, message_id);
        harness
            .session_inbox
            .ack(&harness.child_session_id, &claims[0])
            .await
            .unwrap();
        harness
            .activation
            .force_disposition(SessionActivationDisposition::ActivationReserved);
    }
    let retry = invoke_completed(&tool, args, context()).await.unwrap();
    let retry: serde_json::Value = serde_json::from_str(&retry.result).unwrap();
    assert_eq!(retry[status_field], "queued");
    assert_eq!(retry[id_field], message_id.as_str());
    if compact {
        assert!(retry.get("inbox_generation").is_none());
        assert!(
            harness
                .parent()
                .await
                .agent_runtime_state
                .and_then(|state| state.waiting_for_children)
                .is_none(),
            "the exact receipt retry releases the old implicit wait"
        );
    } else {
        assert_eq!(retry["inbox_generation"], first["inbox_generation"]);
    }
    assert!(retry.get("parent_wait_cleanup").is_none());
    assert_eq!(
        harness
            .session_inbox
            .inspect(&harness.child_session_id)
            .await
            .unwrap()
            .generation,
        1
    );
}

#[tokio::test]
async fn resident_accumulation_keeps_receipt_and_actual_activation_when_wait_cleanup_fails() {
    let harness = build_test_harness_with_storage(None, None, true).await;
    let mut args = json!({
        "action": "create",
        "lifecycle": "resident",
        "name": "reuse-receipt",
        "context": "accumulate",
        "title": "Initial resident task",
        "responsibility": "Inspect the project note",
        "prompt": "Read the existing note",
        "subagent_type": "researcher",
        "workspace": harness.workspace_path.to_string_lossy(),
        "auto_run": false
    });
    let initial = invoke_completed(
        &harness.tool,
        args.clone(),
        subagent_test_ctx(&harness.parent_session_id, "create-resident-for-receipt"),
    )
    .await
    .unwrap();
    let initial: serde_json::Value = serde_json::from_str(&initial.result).unwrap();
    let resident_id = initial["child_session_id"].as_str().unwrap();
    let port = Arc::new(WaitOrderPort::new(
        harness.adapter.clone(),
        harness.storage.clone(),
    ));
    port.fail_wait_rollback.store(true, Ordering::SeqCst);
    harness.activation.fail_next();
    let tool = SubAgentTool::new(port, harness.adapter.clone());
    args["prompt"] = json!("Compare the note with this follow-up");
    args["auto_run"] = json!(true);
    args["wait"] = json!(true);
    let reused = invoke_completed(
        &tool,
        args,
        subagent_test_ctx(
            &harness.parent_session_id,
            "accumulate-resident-for-receipt",
        ),
    )
    .await
    .expect("report the accumulated delivery");
    let reused: serde_json::Value = serde_json::from_str(&reused.result).unwrap();
    assert_eq!(reused["status"], "activation_pending");
    assert_eq!(reused["child_session_id"], resident_id);
    assert_eq!(reused["inbox_generation"], 1);
    assert!(bamboo_domain::SessionMessageId::parse(reused["message_id"].as_str().unwrap()).is_ok());
    assert_eq!(
        reused["parent_wait_cleanup"],
        json!({"status":"unconfirmed","code":"parent_wait_rollback_failed"})
    );
    let inbox = harness.session_inbox.inspect(resident_id).await.unwrap();
    assert_eq!(inbox.generation, 1);
    assert_eq!(inbox.pending + inbox.claimed, 1);
}

#[tokio::test]
async fn send_message_coalesced_retry_preserves_prior_child_wait() {
    let harness = build_test_harness().await;
    harness
        .activation
        .force_disposition(SessionActivationDisposition::ActivationReserved);
    let args = json!({
        "action": "send_message",
        "child_session_id": harness.child_session_id,
        "message": "same durable correction"
    });
    let first = invoke_completed(
        &harness.tool,
        args.clone(),
        subagent_test_ctx(&harness.parent_session_id, "coalesced-retry"),
    )
    .await
    .expect("first delivery queues child");
    let first_payload: serde_json::Value = serde_json::from_str(&first.result).unwrap();
    assert_eq!(first_payload["status"], "queued");

    harness
        .activation
        .force_disposition(SessionActivationDisposition::ActivationCoalesced);
    let retry = invoke_completed(
        &harness.tool,
        args,
        subagent_test_ctx(&harness.parent_session_id, "coalesced-retry"),
    )
    .await
    .expect("idempotent retry is coalesced");
    let retry_payload: serde_json::Value = serde_json::from_str(&retry.result).unwrap();
    assert_eq!(retry_payload["status"], "message_queued");

    let parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    let wait = parent
        .agent_runtime_state
        .as_ref()
        .and_then(|state| state.waiting_for_children.as_ref())
        .expect("first queued delivery still owns the parent wait");
    assert_eq!(wait.child_session_ids, [harness.child_session_id]);
}

#[tokio::test]
async fn resident_accumulate_coalesced_retry_keeps_synchronous_wait_result() {
    let harness = build_test_harness().await;
    let initial = json!({
        "action": "create",
        "title": "Resident",
        "responsibility": "Handle recurring work",
        "prompt": "First task",
        "workspace": harness.workspace_path.to_string_lossy(),
        "lifecycle": "resident",
        "name": "resident-retry",
        "context": "accumulate",
        "auto_run": false,
    });
    invoke_completed(
        &harness.tool,
        initial,
        subagent_test_ctx(&harness.parent_session_id, "resident-initial"),
    )
    .await
    .expect("create idle resident");

    let retry_args = json!({
        "action": "create",
        "title": "Resident",
        "responsibility": "Handle recurring work",
        "prompt": "Second task",
        "workspace": harness.workspace_path.to_string_lossy(),
        "lifecycle": "resident",
        "name": "resident-retry",
        "context": "accumulate",
        "wait": true,
    });
    harness
        .activation
        .force_disposition(SessionActivationDisposition::ActivationReserved);
    let first = invoke_completed(
        &harness.tool,
        retry_args.clone(),
        subagent_test_ctx(&harness.parent_session_id, "resident-wait-retry"),
    )
    .await
    .expect("first resident activation");
    assert_eq!(
        first.display_preference.as_deref(),
        Some("runtime_control:waiting_for_children")
    );

    harness
        .activation
        .force_disposition(SessionActivationDisposition::ActivationCoalesced);
    let retry = invoke_completed(
        &harness.tool,
        retry_args,
        subagent_test_ctx(&harness.parent_session_id, "resident-wait-retry"),
    )
    .await
    .expect("coalesced resident retry");
    assert_eq!(
        retry.display_preference.as_deref(),
        Some("runtime_control:waiting_for_children"),
        "a preserved wait must still suspend the retried resident call"
    );
}

#[tokio::test]
async fn enqueue_child_run_starts_the_notification_relay_for_the_child() {
    // A headless child (nobody subscribed to its own SSE/WS stream) must still
    // get the always-on notification relay started for ITS session id — not
    // just the parent's — so events that only ever appear on the child's own
    // stream (e.g. a background Bash finishing, or critical context pressure
    // inside the child) are classified instead of silently dropped. See the
    // scheduler-owned child launch hook.
    let harness = build_test_harness().await;

    let result = invoke_completed(
        &harness.tool,
        json!({
            "action": "create",
            "title": "Relay child",
            "responsibility": "Exercise ordinary queued child launch",
            "prompt": "Finish immediately",
            "subagent_type": "general-purpose",
            "workspace": harness.workspace_path.to_string_lossy()
        }),
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id: "tool_call_relay",
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx(),
    )
    .await
    .expect("create should enqueue the child and start its relay");
    let payload: serde_json::Value =
        serde_json::from_str(&result.result).expect("create result should be JSON");
    let child_session_id = payload["child_session_id"]
        .as_str()
        .expect("create result child id");

    // `try_begin_relay` only returns `true` the FIRST time it claims a
    // session id; a second call returning `false` proves a relay is already
    // running for the child — the same technique
    // `session_events::ensure_notification_relay_is_idempotent_and_classifies_events`
    // uses.
    assert!(
        !harness
            .notification_service
            .try_begin_relay(child_session_id),
        "enqueue_child_run should have started a relay for the child session"
    );
}

async fn parent_inbox_generation(h: &TestHarness) -> u64 {
    h.session_inbox
        .inspect(&h.parent_session_id)
        .await
        .unwrap()
        .generation
}

async fn compact_cancel(h: &TestHarness, call: &str) -> Result<serde_json::Value, ToolError> {
    let result = invoke_completed(
        &h.tool,
        json!({"intent": "control", "target": h.child_session_id, "message": "cancel"}),
        subagent_test_ctx(&h.parent_session_id, call),
    )
    .await?;
    Ok(serde_json::from_str(&result.result).unwrap())
}

async fn arm_cancel_wait(h: &TestHarness) {
    h.adapter
        .register_parent_wait_for_child(&h.parent_session_id, &h.child_session_id, None)
        .await
        .unwrap();
    assert!(h
        .parent()
        .await
        .agent_runtime_state
        .unwrap()
        .waiting_for_children
        .unwrap()
        .child_session_ids
        .contains(&h.child_session_id));
}

#[tokio::test]
async fn compact_cancel_recovers_a_missed_completion_and_repeats_without_a_second_wake() {
    let h = build_running_child_harness().await;
    // A live runner acknowledges the token and commits cancellation, but its
    // completion callback never arrives. No watchdog runs in this fixture.
    let waiter = install_interruptible_child_with_actor(&h, true).await;
    arm_cancel_wait(&h).await;
    let before = parent_inbox_generation(&h).await;
    let receipt = compact_cancel(&h, "stop").await.unwrap();
    waiter.await.unwrap();
    assert_eq!(receipt["observed_status"], "cancelled");
    assert_eq!(
        h.child().await.last_run_status().as_deref(),
        Some("cancelled")
    );
    let parent = h.parent().await;
    assert!(
        parent
            .agent_runtime_state
            .unwrap()
            .waiting_for_children
            .is_none(),
        "confirmed cancellation left the parent waiting"
    );
    let resumed = parent_inbox_generation(&h).await;
    assert!(
        resumed > before,
        "cancellation must admit a parent resume message"
    );
    assert_eq!(compact_cancel(&h, "repeat").await.unwrap(), receipt);
    assert_eq!(parent_inbox_generation(&h).await, resumed);
}

#[tokio::test]
async fn compact_cancel_reports_unconfirmed_stop_and_keeps_the_parent_wait() {
    let h = build_running_child_harness().await;
    let mut child = h.child().await;
    child
        .metadata
        .insert("runtime.local_task.state".into(), "running".into());
    h.storage.save_session(&child).await.unwrap();
    let waiter = install_interruptible_child(&h).await;
    arm_cancel_wait(&h).await;
    let before = parent_inbox_generation(&h).await;
    let first = compact_cancel(&h, "stop").await.unwrap_err().to_string();
    waiter.await.unwrap();
    assert_eq!(
        compact_cancel(&h, "repeat").await.unwrap_err().to_string(),
        first
    );
    assert!(
        first.contains("cancel") && first.contains("unconfirmed"),
        "{first}"
    );
    assert!(!first.contains("Inspect") && !first.contains(&h.child_session_id));
    assert!(h
        .parent()
        .await
        .agent_runtime_state
        .unwrap()
        .waiting_for_children
        .unwrap()
        .child_session_ids
        .contains(&h.child_session_id));
    assert_eq!(parent_inbox_generation(&h).await, before);
}

#[tokio::test]
async fn compact_cancel_does_not_resume_over_a_running_sibling() {
    let h = build_running_child_harness().await;
    let mut sibling = Session::new_child_of("sibling", &h.parent().await, "gpt-5", "Sibling");
    sibling.set_last_run_status("running");
    h.storage.save_session(&sibling).await.unwrap();
    let waiter = install_interruptible_child(&h).await;
    arm_cancel_wait(&h).await;
    h.adapter
        .register_parent_wait_for_child(&h.parent_session_id, &sibling.id, None)
        .await
        .unwrap();
    let receipt = compact_cancel(&h, "stop-first").await.unwrap();
    waiter.await.unwrap();
    assert_eq!(receipt["observed_status"], "cancelled");
    let wait = h
        .parent()
        .await
        .agent_runtime_state
        .unwrap()
        .waiting_for_children
        .unwrap();
    assert!(wait.child_session_ids.contains(&sibling.id));
    let before = parent_inbox_generation(&h).await;
    assert_eq!(compact_cancel(&h, "repeat-first").await.unwrap(), receipt);
    assert_eq!(parent_inbox_generation(&h).await, before);
}

#[tokio::test]
async fn compact_cancel_stale_receipt_cannot_release_a_successor_wait() {
    let h = build_running_child_harness().await;
    let mut child = h.child().await;
    child.set_last_run_status("cancelled");
    child.cancel_child_launch_generation();
    h.storage.save_session(&child).await.unwrap();
    let cancelled = h.child().await;
    child.advance_child_launch_generation().unwrap();
    child.set_last_run_status("running");
    h.storage.save_session(&child).await.unwrap();
    arm_cancel_wait(&h).await;
    let before = parent_inbox_generation(&h).await;
    h.adapter.reconcile_cancelled_child_wait(&cancelled).await;
    assert!(h
        .parent()
        .await
        .agent_runtime_state
        .unwrap()
        .waiting_for_children
        .unwrap()
        .child_session_ids
        .contains(&h.child_session_id));
    assert_eq!(parent_inbox_generation(&h).await, before);
}

#[tokio::test]
async fn cancel_stops_running_child() {
    let harness = build_test_harness().await;
    // A genuinely RUNNING child carries status "running"/"pending" (every
    // (re)enqueue path resets it before the run; the terminal status is
    // only written when the run ends). The fixture's stale "completed"
    // would otherwise trip the natural-terminal guard in
    // cancel_child_action, which deliberately refuses to overwrite a
    // completed/error outcome that landed while the cancel was in flight.
    {
        let mut child = harness
            .storage
            .load_session(&harness.child_session_id)
            .await
            .unwrap()
            .unwrap();
        child.set_last_run_status("running");
        harness.storage.save_session(&child).await.unwrap();
    }
    let cancel_token = {
        let mut runners = harness.agent_runners.write().await;
        let mut runner = AgentRunner::new();
        runner.status = AgentStatus::Running;
        let token = runner.cancel_token.clone();
        runners.insert(harness.child_session_id.clone(), runner);
        token
    };

    let runners_for_wait = harness.agent_runners.clone();
    let child_id_for_wait = harness.child_session_id.clone();
    let waiter = tokio::spawn(async move {
        cancel_token.cancelled().await;
        let mut runners = runners_for_wait.write().await;
        if let Some(runner) = runners.get_mut(&child_id_for_wait) {
            runner.status = AgentStatus::Cancelled;
        }
    });

    let result = invoke_completed(
        &harness.tool,
        json!({
            "action": "cancel",
            "child_session_id": harness.child_session_id
        }),
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id: "tool_call_cancel",
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx(),
    )
    .await
    .expect("cancel should succeed");

    tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("running Child cancellation must signal the waiter")
        .expect("waiter should finish");

    let payload: serde_json::Value =
        serde_json::from_str(&result.result).expect("tool result should be JSON");
    assert_eq!(payload["status"], "cancelled");
    assert_eq!(payload["child_session_id"], harness.child_session_id);
}

#[tokio::test]
async fn queued_child_cancel_fences_duplicate_deliveries_and_explicit_retry() {
    let before_entered = Arc::new(tokio::sync::Semaphore::new(0));
    let before_release = Arc::new(tokio::sync::Semaphore::new(0));
    let during_entered = Arc::new(tokio::sync::Semaphore::new(0));
    let during_release = Arc::new(tokio::sync::Semaphore::new(0));
    let hook = Arc::new(QueueBoundaryHook {
        before_child: "queued-target".into(),
        before_once: AtomicBool::new(true),
        before_entered: before_entered.clone(),
        before_release: before_release.clone(),
        during_child: "race-target".into(),
        during_once: AtomicBool::new(true),
        during_entered: during_entered.clone(),
        during_release: during_release.clone(),
    });
    let harness = build_test_harness_with_hook(None, None, true, Some(hook), false).await;
    let parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();

    for id in ["queued-target", "queue-sentinel", "race-target"] {
        let mut child = Session::new_child(id, parent.id.clone(), "gpt-5", id);
        child.add_message(Message::system("child system"));
        child.add_message(Message::user("finish the bounded task"));
        child.set_last_run_status("pending");
        assert_eq!(child.advance_child_launch_generation(), Some(1));
        harness.storage.save_session(&child).await.unwrap();
    }
    let target = harness
        .storage
        .load_session("queued-target")
        .await
        .unwrap()
        .unwrap();
    // Duplicate delivery of one generation must never create a second run.
    harness
        .adapter
        .enqueue_child_run(&parent, &target)
        .await
        .unwrap();
    before_entered.acquire().await.unwrap().forget();
    harness
        .adapter
        .enqueue_child_run(&parent, &target)
        .await
        .unwrap();
    let cancelled = invoke_completed(
        &harness.tool,
        json!({"action":"cancel", "child_session_id":"queued-target"}),
        subagent_test_ctx(&parent.id, "cancel-before-dequeue"),
    )
    .await
    .expect("cancel queued generation");
    let cancelled: serde_json::Value = serde_json::from_str(&cancelled.result).unwrap();
    assert_eq!(cancelled["status"], "cancelled");
    let durable = harness
        .storage
        .load_session("queued-target")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(durable.child_launch_generation(), 1);
    assert!(durable.is_child_launch_cancelled(1));
    assert_eq!(durable.last_run_status().as_deref(), Some("cancelled"));

    // A later sentinel completing proves both stale queue copies were
    // dequeued. Neither copy may reserve the target's runner.
    let sentinel = harness
        .storage
        .load_session("queue-sentinel")
        .await
        .unwrap()
        .unwrap();
    harness
        .adapter
        .enqueue_child_run(&parent, &sentinel)
        .await
        .unwrap();
    before_release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if harness
                .storage
                .load_session("queue-sentinel")
                .await
                .unwrap()
                .unwrap()
                .last_run_status()
                .as_deref()
                == Some("completed")
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("sentinel must finish after stale queue entries");
    assert!(harness
        .agent_runners
        .read()
        .await
        .get("queued-target")
        .is_none());

    // A parent's explicit retry prepares a fresh durable generation. It may
    // run even though the old generation remains cancelled.
    child_session::run_child_action(
        harness.adapter.as_ref(),
        &parent,
        "queued-target".into(),
        None,
    )
    .await
    .expect("prepare explicit retry");
    let retry = harness
        .storage
        .load_session("queued-target")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retry.child_launch_generation(), 2);
    assert!(!retry.is_child_launch_cancelled(2));
    harness
        .adapter
        .enqueue_child_run(&parent, &retry)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if harness
                .storage
                .load_session("queued-target")
                .await
                .unwrap()
                .unwrap()
                .last_run_status()
                .as_deref()
                == Some("completed")
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("explicit retry must complete");

    // The dequeue hook now stops a second generation after eligibility was
    // checked while the launch guard is held. Cancellation must wait for the
    // reservation handoff, then stop the runner or retain its real terminal.
    let racing = harness
        .storage
        .load_session("race-target")
        .await
        .unwrap()
        .unwrap();
    harness
        .adapter
        .enqueue_child_run(&parent, &racing)
        .await
        .unwrap();
    during_entered.acquire().await.unwrap().forget();
    let adapter = harness.adapter.clone();
    let cancel_race =
        tokio::spawn(async move { adapter.cancel_child_run_and_wait("race-target").await });
    tokio::task::yield_now().await;
    assert!(
        !cancel_race.is_finished(),
        "cancel must wait for dequeue guard"
    );
    during_release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), cancel_race)
        .await
        .expect("racing cancellation must finish")
        .unwrap()
        .unwrap();
    let racing = harness
        .storage
        .load_session("race-target")
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        racing.last_run_status().as_deref(),
        Some("cancelled" | "completed")
    ));
}

#[tokio::test]
async fn startup_recovers_only_matching_pending_auto_run_intents() {
    let harness = build_test_harness_with_storage(None, None, true).await;
    let parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    // Durable snapshots model a crash at the save-before-enqueue boundary.
    // A draft beside the accepted auto-run must remain inert.
    for (id, auto_run) in [("recover-saved", true), ("recover-draft", false)] {
        let mut child = Session::new_child(id, parent.id.clone(), "gpt-5", id);
        child.add_message(Message::system("child system"));
        child.add_message(Message::user("bounded task"));
        child.set_last_run_status("pending");
        child.advance_child_launch_generation().unwrap();
        if auto_run {
            child.mark_child_auto_run_launch_intent();
        }
        harness.storage.save_session(&child).await.unwrap();
    }
    for (id, status, stale, cancelled) in [
        ("recover-running", "running", false, false),
        ("recover-terminal", "completed", false, false),
        ("recover-stale", "pending", true, false),
        ("recover-cancelled", "pending", false, true),
    ] {
        let mut child = Session::new_child(id, parent.id.clone(), "gpt-5", id);
        child.add_message(Message::system("child system"));
        child.add_message(Message::user("bounded task"));
        child.set_last_run_status(status);
        child.advance_child_launch_generation().unwrap();
        child.mark_child_auto_run_launch_intent();
        if stale {
            child.advance_child_launch_generation().unwrap();
        }
        if cancelled {
            child.cancel_child_launch_generation();
        }
        harness.storage.save_session(&child).await.unwrap();
    }
    let saved = harness
        .storage
        .load_session("recover-saved")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.recoverable_child_launch_generation(), Some(1));
    let draft = harness
        .storage
        .load_session("recover-draft")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(draft.recoverable_child_launch_generation(), None);

    let reopened_store = Arc::new(
        SessionStoreV2::new(harness.workspace_path.parent().unwrap().to_path_buf())
            .await
            .unwrap(),
    );
    let reopened_storage: Arc<dyn Storage> = reopened_store.clone();
    let reopened_adapter = ChildSessionAdapter::new(
        reopened_store,
        reopened_storage.clone(),
        Arc::new(bamboo_storage::LockedSessionStore::new(reopened_storage)),
        harness.adapter.scheduler.acquire().unwrap(),
        harness.adapter.sessions_cache.clone(),
        harness.agent_runners.clone(),
        harness.adapter.session_event_senders.clone(),
        harness.adapter.session_messenger.clone(),
        None,
        harness.adapter.config.clone(),
    );
    assert_eq!(
        reopened_adapter
            .reconcile_pending_child_launches()
            .await
            .unwrap(),
        1
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if harness
                .storage
                .load_session("recover-saved")
                .await
                .unwrap()
                .unwrap()
                .last_run_status()
                .as_deref()
                == Some("completed")
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("saved launch intent should finish after restart");
    assert_eq!(
        reopened_adapter
            .reconcile_pending_child_launches()
            .await
            .unwrap(),
        0
    );
    for (id, status) in [
        ("recover-draft", "pending"),
        ("recover-running", "running"),
        ("recover-terminal", "completed"),
        ("recover-stale", "pending"),
        ("recover-cancelled", "pending"),
    ] {
        assert_eq!(
            harness
                .storage
                .load_session(id)
                .await
                .unwrap()
                .unwrap()
                .last_run_status()
                .as_deref(),
            Some(status),
            "{id} must not launch"
        );
        assert!(harness.agent_runners.read().await.get(id).is_none());
    }
}

#[tokio::test]
async fn repeated_reconcile_during_queued_launch_admits_one_recovery() {
    let entered = Arc::new(tokio::sync::Semaphore::new(0));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let hook = Arc::new(QueueBoundaryHook {
        before_child: "recover-queued".into(),
        before_once: AtomicBool::new(true),
        before_entered: entered.clone(),
        before_release: release.clone(),
        during_child: "unused".into(),
        during_once: AtomicBool::new(false),
        during_entered: Arc::new(tokio::sync::Semaphore::new(0)),
        during_release: Arc::new(tokio::sync::Semaphore::new(0)),
    });
    let harness = build_test_harness_with_hook(None, None, true, Some(hook), false).await;
    let mut child = Session::new_child(
        "recover-queued",
        harness.parent_session_id.clone(),
        "gpt-5",
        "recover-queued",
    );
    child.add_message(Message::system("child system"));
    child.add_message(Message::user("bounded task"));
    child.set_last_run_status("pending");
    child.advance_child_launch_generation().unwrap();
    harness.storage.save_session(&child).await.unwrap();

    let parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    // The admission boundary itself must persist the launch promise before
    // acknowledging a queue entry (Plan promotes a draft this way).
    harness
        .adapter
        .enqueue_child_run(&parent, &child)
        .await
        .unwrap();
    assert_eq!(
        harness
            .storage
            .load_session("recover-queued")
            .await
            .unwrap()
            .unwrap()
            .recoverable_child_launch_generation(),
        Some(1)
    );
    entered.acquire().await.unwrap().forget();
    // Model a fresh reconcile while the original admitted job has not run.
    assert_eq!(
        harness
            .adapter
            .reconcile_pending_child_launches()
            .await
            .unwrap(),
        1
    );
    // The first job is admitted but has not reserved a runner. Repeated boot
    // reconciliation must not add another copy to the process queue.
    assert_eq!(
        harness
            .adapter
            .reconcile_pending_child_launches()
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        harness
            .adapter
            .reconcile_pending_child_launches()
            .await
            .unwrap(),
        0
    );
    assert!(harness
        .agent_runners
        .read()
        .await
        .get("recover-queued")
        .is_none());
    release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if harness
                .storage
                .load_session("recover-queued")
                .await
                .unwrap()
                .unwrap()
                .last_run_status()
                .as_deref()
                == Some("completed")
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("queued launch should finish once released");
    assert_eq!(
        harness
            .adapter
            .reconcile_pending_child_launches()
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn legacy_subagent_list_is_rejected_with_existing_children() {
    let harness = build_test_harness().await;

    let error = invoke_completed(
        &harness.tool,
        json!({"action": "list"}),
        subagent_test_ctx(&harness.parent_session_id, "removed-list"),
    )
    .await
    .expect_err("the legacy action must not return child records");

    assert!(
        matches!(error, ToolError::InvalidArguments(ref detail)
            if detail.contains("action=list has been removed") && detail.contains("session_control")),
        "{error:?}"
    );
}

#[tokio::test]
async fn get_returns_runner_diagnostics() {
    let harness = build_test_harness().await;

    // Set up a running runner with diagnostic fields populated.
    {
        let mut runners = harness.agent_runners.write().await;
        let mut runner = AgentRunner::new();
        runner.status = AgentStatus::Running;
        runner.last_tool_name = Some("Read".to_string());
        runner.last_tool_phase = Some("begin".to_string());
        runner.round_count = 3;
        runners.insert(harness.child_session_id.clone(), runner);
    }

    let result = invoke_completed(
        &harness.tool,
        json!({
            "action": "get",
            "child_session_id": harness.child_session_id
        }),
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id: "tool_call_get_diagnostics",
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx(),
    )
    .await
    .expect("get should succeed");

    let payload: serde_json::Value =
        serde_json::from_str(&result.result).expect("tool result should be JSON");
    assert_eq!(payload["child_session_id"], harness.child_session_id);
    assert_eq!(payload["is_running"], true);
    assert_eq!(payload["last_tool_name"], "Read");
    assert_eq!(payload["last_tool_phase"], "begin");
    assert_eq!(payload["round_count"], 3);
    assert!(payload["runner_started_at"].is_string());
    assert!(payload.get("guidance").is_some());
}

#[tokio::test]
async fn get_reports_unconfirmed_stop_when_native_child_host_lease_expired() {
    assert_child_overview_stop_guidance(true).await;
}

#[tokio::test]
async fn get_preserves_running_guidance_when_native_child_host_lease_is_live() {
    assert_child_overview_stop_guidance(false).await;
}

async fn assert_child_overview_stop_guidance(lease_expired: bool) {
    use bamboo_domain::{
        ActorActivationClaim, ActorControlPlaneBinding, ActorPlacementIntent, ActorSnapshotLimits,
        ActorSnapshotPort, ActorSnapshotPrincipal, PublicLocalTaskReason, PublicLocalTaskState,
    };
    use chrono::{TimeDelta, Utc};

    let harness = build_test_harness_with_storage(None, None, true).await;
    let store = &harness.adapter.session_store;
    let mut child = harness.child().await;
    let run_id = "quiet-native-child";
    let observed_at = Utc::now();
    child.set_last_run_status("running");
    for (key, value) in [
        ("runtime.kind", "external".into()),
        ("external.protocol", "actor".into()),
        ("external.agent_id", "local-actor".into()),
        ("runtime.local_task.state", "running".into()),
        ("runtime.local_task.run_id", run_id.into()),
        (
            "runtime.local_task.child_birth",
            child.created_at.to_rfc3339(),
        ),
        ("runtime.local_task.observed_at", observed_at.to_rfc3339()),
    ] {
        child.metadata.insert(key.into(), value);
    }
    store.save_session(&child).await.unwrap();
    store
        .ensure_actor(&harness.parent_session_id)
        .await
        .unwrap();
    store.ensure_actor(&child.id).await.unwrap();
    store
        .bind_control_plane(
            &child.id,
            ActorControlPlaneBinding {
                policy_revision: None,
                placement_intent: Some(ActorPlacementIntent::Local),
            },
        )
        .await
        .unwrap();
    let claimed_at = if lease_expired {
        observed_at - TimeDelta::minutes(2)
    } else {
        observed_at
    };
    let activation = store
        .claim_activation(&ActorActivationClaim {
            actor_id: child.id.clone(),
            run_id: run_id.into(),
            lease_owner: "lost-native-host".into(),
            lease_expires_at: claimed_at + TimeDelta::minutes(1),
            inbox_generation: 0,
            placement_ref: None,
            now: claimed_at,
        })
        .await
        .unwrap();
    store
        .start_activation(&activation.fence(), claimed_at)
        .await
        .unwrap();
    let snapshot = store
        .actor_subtree_snapshot_v2(
            ActorSnapshotPrincipal::host_owner(),
            &child.root_session_id,
            &child.id,
            ActorSnapshotLimits::default(),
        )
        .await
        .unwrap();
    let observation = snapshot.nodes[0].local_task.as_ref().unwrap();
    if lease_expired {
        assert_eq!(observation.state, PublicLocalTaskState::StopUnconfirmed);
        assert_eq!(
            observation.reason,
            Some(PublicLocalTaskReason::LeaseExpiredWithoutStop)
        );
    } else {
        assert_eq!(observation.state, PublicLocalTaskState::Running);
        assert_eq!(observation.reason, None);
    }
    let actor_before = store.inspect_actor(&child.id).await.unwrap();
    let session_before = harness.child().await;

    let result = invoke_completed(
        &harness.tool,
        json!({"action": "get", "child_session_id": child.id}),
        child_inspection_ctx(&harness.parent_session_id),
    )
    .await
    .unwrap();
    let payload: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    let guidance = payload["guidance"].as_str().unwrap();
    assert_eq!(payload["last_run_status"], "running");
    if lease_expired {
        assert!(guidance.contains("could not confirm"), "{payload}");
        assert!(!guidance.contains("Child is active"), "{guidance}");
        assert!(!guidance.contains("interrupt_running=true"), "{guidance}");
    } else {
        assert!(guidance.starts_with("Child is active."), "{guidance}");
    }
    assert_eq!(harness.activation.calls.load(Ordering::SeqCst), 0);
    assert_eq!(store.inspect_actor(&child.id).await.unwrap(), actor_before);
    let session_after = harness.child().await;
    assert_eq!(
        session_after.last_run_status(),
        session_before.last_run_status()
    );
    assert_eq!(session_after.metadata, session_before.metadata);
    assert_eq!(session_after.updated_at, session_before.updated_at);
}

fn child_inspection_ctx(parent_session_id: &str) -> ToolCtx {
    ToolExecutionContext {
        executing_supervisor: None,
        session_id: Some(parent_session_id),
        root_session_id: None,
        tool_call_id: "tool_call_inspect_child",
        event_tx: None,
        available_tool_schemas: None,
        bypass_permissions: false,
        auto_approve_permissions: false,
        plan_read_only: false,
        can_async_resume: false,
        bash_completion_sink: None,
        pre_parsed_args: None,
    }
    .to_tool_ctx()
}

async fn inspect_child(
    tool: &SubAgentTool,
    parent_session_id: &str,
    args: serde_json::Value,
) -> serde_json::Value {
    let result = invoke_completed(tool, args, child_inspection_ctx(parent_session_id))
        .await
        .expect("authorized child inspection");
    serde_json::from_str(&result.result).expect("inspection JSON")
}

#[tokio::test]
async fn child_inspection_pages_long_utf8_result_after_storage_restart() {
    let harness = build_test_harness_with_storage(None, None, true).await;
    let answer = "汉字🙂résumé\n".repeat(1600);
    let mut child = harness
        .storage
        .load_session(&harness.child_session_id)
        .await
        .unwrap()
        .unwrap();
    child.add_message(Message::assistant(answer.clone(), None));
    child
        .metadata
        .insert("assignment_prompt".into(), "任务".repeat(4000));
    harness.storage.save_session(&child).await.unwrap();

    let overview = inspect_child(
        &harness.tool,
        &harness.parent_session_id,
        json!({"action": "get", "child_session_id": harness.child_session_id}),
    )
    .await;
    assert!(overview["prompt"].as_str().unwrap().len() <= 2048);
    assert!(overview["truncated_fields"]
        .as_array()
        .unwrap()
        .iter()
        .any(|field| field == "prompt"));
    assert!(overview["inspection_hint"]
        .as_str()
        .unwrap()
        .contains("metadata"));

    let messages = inspect_child(
        &harness.tool,
        &harness.parent_session_id,
        json!({
            "action": "get",
            "child_session_id": harness.child_session_id,
            "view": "messages",
            "limit": 2,
        }),
    )
    .await;
    assert_eq!(messages["messages"].as_array().unwrap().len(), 2);
    assert!(messages["next_cursor"].is_string());
    assert!(
        messages["messages"][0]["content_preview"]
            .as_str()
            .unwrap()
            .len()
            <= 512
    );

    let first_result = inspect_child(
        &harness.tool,
        &harness.parent_session_id,
        json!({
            "action": "get",
            "child_session_id": harness.child_session_id,
            "view": "result",
            "max_bytes": 113,
        }),
    )
    .await;
    assert_eq!(first_result["available"], true);
    assert!(first_result["next_cursor"].is_string());
    assert!(first_result["text"].as_str().unwrap().len() <= 113);

    // Re-open the durable V2 store with a fresh adapter/tool, as a server
    // restart would. The old in-memory cache cannot supply any next slice.
    let bamboo_home = harness.workspace_path.parent().unwrap().to_path_buf();
    let reopened_store = Arc::new(SessionStoreV2::new(bamboo_home).await.unwrap());
    let reopened_storage: Arc<dyn Storage> = reopened_store.clone();
    let reopened_adapter = Arc::new(ChildSessionAdapter {
        browser: None,
        session_store: reopened_store,
        storage: reopened_storage.clone(),
        persistence: Arc::new(bamboo_storage::LockedSessionStore::new(reopened_storage)),
        session_messenger: None,
        scheduler: harness.adapter.scheduler.clone(),
        sessions_cache: Arc::default(),
        agent_runners: Arc::new(RwLock::new(HashMap::new())),
        session_event_senders: Arc::new(RwLock::new(HashMap::new())),
        subagent_model_resolver: None,
        config: harness.adapter.config.clone(),
        project_store: harness.adapter.project_store.clone(),
        workspace_resolver: harness.adapter.workspace_resolver.clone(),
        parent_wait_slots: Arc::new(dashmap::DashMap::new()),
        recovered_launches: Arc::new(dashmap::DashMap::new()),
    });
    let reopened_tool = SubAgentTool::new(reopened_adapter.clone(), reopened_adapter);
    let message_next = inspect_child(
        &reopened_tool,
        &harness.parent_session_id,
        json!({
            "action": "get",
            "child_session_id": harness.child_session_id,
            "view": "messages",
            "cursor": messages["next_cursor"],
            "limit": 2,
        }),
    )
    .await;
    assert_eq!(message_next["messages"][0]["index"], 2);

    let mut reassembled = first_result["text"].as_str().unwrap().to_string();
    let mut cursor = first_result["next_cursor"].as_str().map(str::to_string);
    while let Some(next) = cursor {
        let page = inspect_child(
            &reopened_tool,
            &harness.parent_session_id,
            json!({
                "action": "get",
                "child_session_id": harness.child_session_id,
                "view": "result",
                "cursor": next,
                "max_bytes": 113,
            }),
        )
        .await;
        assert!(page["text"].as_str().unwrap().len() <= 113);
        reassembled.push_str(page["text"].as_str().unwrap());
        cursor = page["next_cursor"].as_str().map(str::to_string);
    }
    assert_eq!(reassembled, answer);
}

#[tokio::test]
async fn child_inspection_allows_verified_ancestors_but_not_other_roots() {
    let harness = build_test_harness_with_storage(None, None, true).await;
    let root = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    let nested_parent = Session::new_child_of("nested-parent", &root, "gpt-5", "Nested parent");
    let mut grandchild = Session::new_child_of("grandchild", &nested_parent, "gpt-5", "Grandchild");
    grandchild.add_message(Message::assistant("nested answer", None));
    harness.storage.save_session(&nested_parent).await.unwrap();
    harness.storage.save_session(&grandchild).await.unwrap();

    let root_result = invoke_completed(
        &harness.tool,
        json!({"action": "get", "child_session_id": grandchild.id, "view": "result"}),
        child_inspection_ctx(&harness.parent_session_id),
    )
    .await
    .unwrap();
    let root_result: serde_json::Value = serde_json::from_str(&root_result.result).unwrap();
    assert_eq!(root_result["text"], "nested answer");

    let outsider = Session::new("unrelated-root", "gpt-5");
    harness.storage.save_session(&outsider).await.unwrap();
    assert!(invoke_completed(
        &harness.tool,
        json!({"action": "get", "child_session_id": grandchild.id, "view": "result"}),
        child_inspection_ctx(&outsider.id),
    )
    .await
    .is_err());

    let nested = inspect_child(
        &harness.tool,
        &nested_parent.id,
        json!({"action": "get", "child_session_id": grandchild.id, "view": "result"}),
    )
    .await;
    assert_eq!(nested["text"], "nested answer");

    let wrong_cursor = inspect_child(
        &harness.tool,
        &harness.parent_session_id,
        json!({
            "action": "get",
            "child_session_id": harness.child_session_id,
            "view": "messages",
            "limit": 1,
        }),
    )
    .await;
    let cursor_error = invoke_completed(
        &harness.tool,
        json!({
            "action": "get",
            "child_session_id": grandchild.id,
            "view": "messages",
            "cursor": wrong_cursor["next_cursor"],
        }),
        child_inspection_ctx(&nested_parent.id),
    )
    .await
    .unwrap_err();
    assert!(cursor_error.to_string().contains("invalid or stale"));
}

#[tokio::test]
async fn create_returns_duration_hint() {
    let harness = build_test_harness().await;

    let result = invoke_completed(
        &harness.tool,
        json!({
            "action": "create",
            "title": "Test Child",
            "responsibility": "Do something",
            "prompt": "Do something useful",
            "subagent_type": "general-purpose",
            "workspace": harness.workspace_path.to_string_lossy()
        }),
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id: "tool_call_create_hint",
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx(),
    )
    .await
    .expect("create should succeed");

    let payload: serde_json::Value =
        serde_json::from_str(&result.result).expect("tool result should be JSON");
    let note = payload["note"].as_str().expect("note should be present");
    assert!(
        note.contains("30-120 seconds"),
        "note should contain estimated duration hint: {note}"
    );
    assert!(
        note.contains("send_message"),
        "note should mention send_message: {note}"
    );
    // Default create now runs in the background and does NOT suspend the
    // parent: the result must not carry the waiting_for_children control.
    assert_ne!(
        result.display_preference.as_deref(),
        Some("runtime_control:waiting_for_children"),
        "default create must not suspend the parent"
    );
    assert_eq!(payload["status"].as_str(), Some("running_in_background"));
}

#[tokio::test]
async fn create_persists_explicit_reasoning_effort_to_child_session() {
    let harness = build_test_harness().await;

    let result = invoke_completed(
        &harness.tool,
        json!({
            "action": "create",
            "title": "Reasoning Child",
            "responsibility": "Investigate hard problem",
            "prompt": "Think carefully step by step",
            "subagent_type": "general-purpose",
            "workspace": harness.workspace_path.to_string_lossy(),
            "auto_run": false,
            "reasoning_effort": "high"
        }),
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id: "tool_call_create_with_effort",
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx(),
    )
    .await
    .expect("create should succeed");

    let payload: serde_json::Value =
        serde_json::from_str(&result.result).expect("tool result should be JSON");
    assert_eq!(
        payload["reasoning_effort"].as_str(),
        Some("high"),
        "tool result should echo the resolved reasoning_effort"
    );

    let child_id = payload["child_session_id"]
        .as_str()
        .expect("child_session_id present")
        .to_string();
    let child = harness
        .storage
        .load_session(&child_id)
        .await
        .expect("child should be persisted")
        .expect("child session should exist");
    assert_eq!(
        child.reasoning_effort,
        Some(bamboo_domain::ReasoningEffort::High),
        "child.reasoning_effort should reflect the explicit override"
    );
}

#[tokio::test]
async fn create_without_reasoning_effort_leaves_child_at_provider_default() {
    let harness = build_test_harness().await;

    let result = invoke_completed(
        &harness.tool,
        json!({
            "action": "create",
            "title": "Default Child",
            "responsibility": "Quick lookup",
            "prompt": "Read a file and summarise",
            "subagent_type": "general-purpose",
            "workspace": harness.workspace_path.to_string_lossy(),
            "auto_run": false
        }),
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id: "tool_call_create_default_effort",
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx(),
    )
    .await
    .expect("create should succeed");

    let payload: serde_json::Value =
        serde_json::from_str(&result.result).expect("tool result should be JSON");
    assert!(
        payload["reasoning_effort"].is_null(),
        "tool result should report null reasoning_effort when omitted, got {:?}",
        payload["reasoning_effort"]
    );

    let child_id = payload["child_session_id"]
        .as_str()
        .expect("child_session_id present")
        .to_string();
    let child = harness
        .storage
        .load_session(&child_id)
        .await
        .expect("child should be persisted")
        .expect("child session should exist");
    assert_eq!(
        child.reasoning_effort, None,
        "child.reasoning_effort should stay at None (provider default) when caller omits it; \
             children must NOT inherit the parent's reasoning_effort"
    );
}

#[tokio::test]
async fn update_can_change_reasoning_effort_on_existing_child() {
    let harness = build_test_harness().await;

    // Pre-condition: the seeded child has reasoning_effort = None.
    let seeded = harness
        .storage
        .load_session(&harness.child_session_id)
        .await
        .expect("seeded child should load")
        .expect("seeded child exists");
    assert_eq!(seeded.reasoning_effort, None);

    let _ = invoke_completed(
        &harness.tool,
        json!({
            "action": "update",
            "child_session_id": harness.child_session_id,
            "reasoning_effort": "max"
        }),
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id: "tool_call_update_effort",
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx(),
    )
    .await
    .expect("update should succeed");

    let updated = harness
        .storage
        .load_session(&harness.child_session_id)
        .await
        .expect("updated child should load")
        .expect("child still exists");
    assert_eq!(
        updated.reasoning_effort,
        Some(bamboo_domain::ReasoningEffort::Max),
        "update should persist the new reasoning_effort"
    );
}

#[tokio::test]
async fn delete_removes_child() {
    let harness = build_test_harness().await;

    let result = invoke_completed(
        &harness.tool,
        json!({
            "action": "delete",
            "child_session_id": harness.child_session_id
        }),
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id: "tool_call_delete",
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx(),
    )
    .await
    .expect("delete should succeed");

    let payload: serde_json::Value =
        serde_json::from_str(&result.result).expect("tool result should be JSON");
    assert_eq!(payload["deleted"], true);

    let child = harness
        .storage
        .load_session(&harness.child_session_id)
        .await
        .unwrap();
    assert!(child.is_none());
}

#[tokio::test]
async fn create_requires_workspace() {
    let harness = build_test_harness().await;

    let err = invoke_completed(
        &harness.tool,
        json!({
            "action": "create",
            "title": "No Workspace Child",
            "responsibility": "Test workspace validation",
            "prompt": "Do something",
            "subagent_type": "general-purpose"
        }),
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id: "tool_call_no_workspace",
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx(),
    )
    .await
    .unwrap_err();

    match err {
        ToolError::InvalidArguments(msg) => {
            assert!(
                msg.contains("workspace"),
                "error should mention workspace: {msg}"
            );
        }
        other => panic!("expected InvalidArguments error, got: {other:?}"),
    }
}

#[tokio::test]
async fn assigned_child_without_parent_workspace_uses_project_path() {
    let harness = build_test_harness().await;
    let project_path = tempfile::tempdir().expect("Project path");
    let project = harness
        .project_store
        .create_with_project_path(
            "Child Project",
            None,
            project_path.path().to_string_lossy(),
            Vec::new(),
        )
        .expect("Project");
    let mut parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .expect("load parent")
        .expect("parent");
    parent.set_project_id_meta(project.id.to_string());
    parent.workspace = None;
    harness
        .storage
        .save_session(&parent)
        .await
        .expect("save parent");

    let result = invoke_completed(
        &harness.tool,
        json!({
            "action": "create",
            "title": "Project Default Child",
            "responsibility": "Verify Project fallback",
            "prompt": "Inspect the Project.",
            "auto_run": false
        }),
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id: "tool_call_project_default_workspace",
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx(),
    )
    .await
    .expect("assigned child should use Project path");
    let payload: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    let child_id = payload["child_session_id"].as_str().unwrap();
    let child = harness
        .storage
        .load_session(child_id)
        .await
        .expect("load child")
        .expect("child");
    let expected =
        bamboo_config::paths::path_to_display_string(&project_path.path().canonicalize().unwrap());
    assert_eq!(
        child.workspace_path_meta().as_deref(),
        Some(expected.as_str())
    );
    assert_eq!(
        child.project_id_meta().as_deref(),
        Some(project.id.as_str())
    );
    assert_eq!(
        child
            .metadata
            .get(bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY)
            .map(String::as_str),
        Some("project_default")
    );

    let moved_project_path = tempfile::tempdir().expect("Moved Project path");
    let updated = harness
        .project_store
        .update_with_project_path(
            &project.id,
            project.revision,
            moved_project_path.path().to_string_lossy().as_ref(),
            |_| Ok(()),
        )
        .expect("move Project path");
    parent.workspace = Some(expected.clone());
    parent.set_workspace_path_meta(expected);
    parent.metadata.insert(
        bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY.to_string(),
        bamboo_engine::project_context::WorkspaceSource::ProjectDefault
            .as_str()
            .to_string(),
    );
    harness
        .storage
        .save_session(&parent)
        .await
        .expect("save stale default-derived parent");
    let result = invoke_completed(
        &harness.tool,
        json!({
            "action": "create",
            "title": "Moved Project Default Child",
            "responsibility": "Verify current Project fallback",
            "prompt": "Inspect the moved Project.",
            "auto_run": false
        }),
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id: "tool_call_moved_project_default_workspace",
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx(),
    )
    .await
    .expect("child should follow Project path CAS");
    let payload: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    let moved_child = harness
        .storage
        .load_session(payload["child_session_id"].as_str().unwrap())
        .await
        .expect("load moved child")
        .expect("moved child");
    assert_eq!(
        moved_child.workspace_path_meta().as_deref(),
        updated.project_path.as_deref()
    );
}

#[tokio::test]
async fn create_sets_child_workspace() {
    let harness = build_test_harness().await;

    let result = invoke_completed(
        &harness.tool,
        json!({
            "action": "create",
            "title": "Workspace Child",
            "responsibility": "Test workspace propagation",
            "prompt": "Do something",
            "subagent_type": "general-purpose",
            "workspace": harness.workspace_path.to_string_lossy(),
            "auto_run": false
        }),
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(harness.parent_session_id.as_str()),
            root_session_id: None,
            tool_call_id: "tool_call_workspace",
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx(),
    )
    .await
    .expect("create should succeed with workspace");

    let payload: serde_json::Value =
        serde_json::from_str(&result.result).expect("tool result should be JSON");
    let child_id = payload["child_session_id"]
        .as_str()
        .expect("child_session_id should be present")
        .to_string();

    let child = harness
        .storage
        .load_session(&child_id)
        .await
        .expect("child should be persisted")
        .expect("child session should exist");
    assert_eq!(
        child.workspace,
        Some(harness.workspace_path.to_string_lossy().into_owned()),
        "child workspace should be set from create args"
    );
}

fn child_report_fixture() -> serde_json::Value {
    json!({"version":1,"outcome":"blocked","summary":"Reported claim 🪷",
        "reported_evidence":[{"description":"Not host verified","reference":"/unreadable/reported/path","sha256":null}],
        "reported_verification":[{"check":"focused check","reported_status":"unknown","details":""}],
        "proposals":[],"blockers":["Need a decision"],"open_decisions":[]})
}

#[tokio::test]
async fn compact_chat_creates_a_durable_child_with_the_complete_message() {
    let h = build_test_harness_with_storage(None, None, true).await;
    configure_test_runtime_models(&h, &["gpt-5", "private/custom-child"]).await;
    let mut parent = h
        .storage
        .load_session(&h.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    let workspace = h.workspace_path.to_string_lossy().into_owned();
    parent.workspace = None;
    parent.set_workspace_path_meta(workspace);
    parent.metadata_version += 1;
    h.storage.save_session(&parent).await.unwrap();
    let port = Arc::new(WaitOrderPort::new(h.adapter.clone(), h.storage.clone()));
    port.expect_wait_on_enqueue.store(false, Ordering::SeqCst);
    port.skip_successful_enqueue.store(true, Ordering::SeqCst);
    let tool = SubAgentTool::new(port.clone(), h.adapter.clone());
    let message = "  Analyze this complete task 🪷\n\nPreserve every instruction and the trailing whitespace.  ";
    let before = h.adapter.session_store.list_index_entries().await.len();
    let rejected = invoke_completed(
        &tool,
        json!({"message":message, "model":"relay:upstream-only"}),
        subagent_test_ctx(&h.parent_session_id, "compact-rejected-model"),
    )
    .await
    .unwrap_err();
    assert!(
        rejected.to_string().contains("model route is not admitted"),
        "{rejected}"
    );
    assert!(!rejected.to_string().contains("upstream-only"));
    assert_eq!(
        h.adapter.session_store.list_index_entries().await.len(),
        before
    );
    assert!(port.last_admit_child_id.read().unwrap().is_none());

    for (index, args) in [
        json!({"message":message}),
        json!({"intent":"chat", "role":"explorer", "target":"", "reply_to":"", "message":message, "max_total_secs":45}),
        json!({"message":message, "model":"relay:private/custom-child", "reasoning_effort":"max"}),
    ]
    .into_iter()
    .enumerate()
    {
        let result = invoke_completed(
            &tool,
            args,
            subagent_test_ctx(&h.parent_session_id, &format!("compact-create-{index}")),
        )
        .await
        .unwrap_or_else(|error| panic!("compact create variant {index} failed: {error}"));
        let payload: serde_json::Value = serde_json::from_str(&result.result).unwrap();
        let child_id = payload["actor_id"].as_str().unwrap();
        assert_eq!(payload["observed_status"], "running_in_background");
        assert_eq!(
            port.last_admit_child_id.read().unwrap().as_deref(),
            Some(child_id)
        );
        let child = h.storage.load_session(child_id).await.unwrap().unwrap();
        assert_eq!(
            child.metadata.get(bamboo_orchestration::work_lifetime::REQUESTED_CHILD_TOTAL_SECS).map(String::as_str),
            (index == 1).then_some("45"),
        );
        assert_eq!(payload["model"], child.model);
        assert_eq!(
            payload["model_ref"],
            serde_json::to_value(&child.model_ref).unwrap()
        );
        assert_eq!(
            payload["reasoning_effort"],
            serde_json::to_value(child.reasoning_effort).unwrap()
        );
        let overview = invoke_completed(
            &tool,
            json!({"intent":"inspect", "target":child_id}),
            subagent_test_ctx(
                &h.parent_session_id,
                &format!("compact-model-observation-{index}"),
            ),
        )
        .await
        .unwrap();
        let overview: serde_json::Value = serde_json::from_str(&overview.result).unwrap();
        assert_eq!(overview["model"], payload["model"]);
        assert_eq!(overview["model_ref"], payload["model_ref"]);
        assert_eq!(overview["reasoning_effort"], payload["reasoning_effort"]);
        assert_eq!(
            child.parent_session_id.as_deref(),
            Some(h.parent_session_id.as_str())
        );
        assert_eq!(child.metadata["assignment_prompt"], message);
        // Named roles encode the complete task as JSON in their protected
        // context packet; the generic worker keeps the literal assignment.
        let visible_assignment = if index == 1 {
            serde_json::to_string(message).unwrap()
        } else {
            message.to_owned()
        };
        assert!(child
            .messages
            .iter()
            .any(|m| m.role == Role::User && m.content.contains(&visible_assignment)));
        if index == 1 {
            assert_eq!(child.subagent_type().as_deref(), Some("explorer"));
            assert!(!child.agent_runtime_state.as_ref().unwrap().read_only);
            assert_eq!(
                child_session::named_profile::named_profile_tool_names(&child)
                    .unwrap()
                    .unwrap(),
                ["exec_command", "write_stdin", "Glob", "Read", "ViewImage"]
            );
        }
        if index == 2 {
            assert_eq!(child.model, "private/custom-child");
            assert_eq!(child.model_ref.unwrap().provider, "relay");
            assert_eq!(
                child.reasoning_effort,
                Some(bamboo_domain::ReasoningEffort::Max)
            );
        }
        assert_eq!(
            child.workspace.as_deref(),
            Some(h.workspace_path.to_str().unwrap())
        );
        assert!(serde_json::to_vec(&result).unwrap().len() <= 8192);
        assert!(payload.get("child_session_id").is_none());
        assert!(payload.get("runtime_kind").is_none());
    }
    let before = h.adapter.session_store.list_index_entries().await.len();
    let agents = h.adapter.session_store.bamboo_home_dir().join("agents");
    tokio::fs::create_dir_all(&agents).await.unwrap();
    let profile = agents.join("worker.md");
    tokio::fs::write(
        &profile,
        "---\nschema_version: 1\nname: worker\ndescription: Pinned Worker\nmodel_hint: relay:gpt-5\n---\nFollow the Worker profile.\n",
    )
    .await
    .unwrap();
    for route in ["named-profile", "external", "unsupported-local-executor"] {
        if route == "external" {
            tokio::fs::remove_file(&profile).await.unwrap();
            h.adapter.config.write().await.extra.insert(
                "subagentRouting".into(),
                json!({"worker":{"runtime":"external","agent_id":"remote-worker"}}),
            );
        }
        if route == "unsupported-local-executor" {
            h.adapter
                .config
                .write()
                .await
                .extra
                .remove("subagentRouting");
            port.reject_builtin_route.store(true, Ordering::SeqCst);
        }
        if route != "named-profile" {
            let rejected = invoke_completed(
                &tool,
                json!({"message":message, "max_total_secs":30}),
                subagent_test_ctx(&h.parent_session_id, &format!("limit-{route}")),
            )
            .await
            .unwrap_err();
            assert!(
                rejected.to_string().contains("max_total_secs"),
                "{route}: {rejected}"
            );
            assert_eq!(
                h.adapter.session_store.list_index_entries().await.len(),
                before
            );
        }
        let rejected = invoke_completed(
            &tool,
            json!({"message":message, "model":"relay:private/custom-child"}),
            subagent_test_ctx(&h.parent_session_id, route),
        )
        .await
        .unwrap_err();
        assert!(
            rejected.to_string().contains("model route is not admitted"),
            "{route}: {rejected}"
        );
        assert_eq!(
            h.adapter.session_store.list_index_entries().await.len(),
            before
        );
    }
    let schema = tool.parameters_schema();
    assert_eq!(schema["properties"].as_object().unwrap().len(), 10);
    assert_eq!(schema["properties"]["max_total_secs"]["type"], "integer");
    assert_eq!(schema["properties"]["until"]["type"], "object");
    assert_eq!(schema["properties"]["write_paths"]["type"], "array");
    assert!(schema["properties"].get("model").is_some());
    assert!(schema["properties"].get("reasoning_effort").is_some());
    assert!(schema["properties"].get("action").is_none());
}

#[tokio::test]
async fn compact_named_child_preserves_a_large_assignment_without_counting_it_twice() {
    let h = build_test_harness_with_storage(None, None, true).await;
    let mut parent = h
        .storage
        .load_session(&h.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    parent.workspace = None;
    parent.set_workspace_path_meta(h.workspace_path.to_string_lossy().into_owned());
    parent.metadata_version += 1;
    h.storage.save_session(&parent).await.unwrap();
    let port = Arc::new(WaitOrderPort::new(h.adapter.clone(), h.storage.clone()));
    port.expect_wait_on_enqueue.store(false, Ordering::SeqCst);
    port.skip_successful_enqueue.store(true, Ordering::SeqCst);
    let tool = SubAgentTool::new(port, h.adapter.clone());

    // Match the incident's UTF-8 byte length while remaining below the
    // per-line bound. A duplicate required brief exceeds the 16 KiB budget.
    let message = format!(
        "{}{}",
        format!("{}\n", "界".repeat(333)).repeat(8),
        "x".repeat(412)
    );
    assert_eq!(message.len(), 8412);
    let result = invoke_completed(
        &tool,
        json!({"role":"implementer", "message":message}),
        subagent_test_ctx(&h.parent_session_id, "compact-large-named-child"),
    )
    .await
    .expect("the complete named-child assignment must fit once");
    let payload: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    let child = h
        .storage
        .load_session(payload["actor_id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(child.metadata["assignment_prompt"], message);
    let binding = bamboo_domain::ChildContextBinding::from_session(&child)
        .expect("the protected assignment remains valid")
        .expect("named child has a protected assignment");
    let encoded = serde_json::to_string(&message).unwrap();
    assert_eq!(
        binding
            .payload
            .required_assignment
            .matches(&encoded)
            .count(),
        1
    );
}

#[tokio::test]
async fn compact_named_child_reports_a_real_budget_overflow_without_creating_a_child() {
    let h = build_test_harness_with_storage(None, None, true).await;
    let mut parent = h
        .storage
        .load_session(&h.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    parent.workspace = None;
    parent.set_workspace_path_meta(h.workspace_path.to_string_lossy().into_owned());
    parent.metadata_version += 1;
    h.storage.save_session(&parent).await.unwrap();
    let before = h.adapter.session_store.list_index_entries().await.len();
    let message = format!("{}\n", "x".repeat(1000)).repeat(20);
    let error = invoke_completed(
        &h.tool,
        json!({"role":"implementer", "message":message}),
        subagent_test_ctx(&h.parent_session_id, "compact-over-budget-child"),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, ToolError::InvalidArguments(message)
        if message == bamboo_domain::ChildContextPacketError::Budget.to_string()));
    assert_eq!(
        h.adapter.session_store.list_index_entries().await.len(),
        before
    );
}

#[tokio::test]
async fn host_routed_child_omits_and_rejects_root_condition_waits() {
    let harness = build_test_harness().await;
    let (bridge, mut requests) = bamboo_subagent::executor::HostBridge::channel();
    let mut expected = harness.tool.parameters_schema();
    expected["properties"]
        .as_object_mut()
        .unwrap()
        .remove("until")
        .unwrap();
    let tool = harness
        .tool
        .with_owned_tree_host(bridge, harness.child_session_id.clone(), false);
    assert_eq!(tool.parameters_schema(), expected);
    let denied = tokio::time::timeout(
        Duration::from_secs(5),
        invoke_completed(
            &tool,
            json!({"intent":"wait","until":{"deadline_ms":5000,
                "conditions":[{"kind":"child_completed","target":"grandchild"}]}}),
            child_inspection_ctx(&harness.child_session_id),
        ),
    )
    .await
    .expect("condition wait must fail before requesting the Host")
    .unwrap_err();
    assert!(denied.to_string().contains("writable Root"));
    assert!(requests.try_recv().is_err());
}

#[tokio::test]
async fn forwarded_inspection_redacts_generic_host_retry_advice() {
    let harness = build_test_harness().await;
    let (bridge, mut requests) = bamboo_subagent::executor::HostBridge::channel();
    let tool = harness
        .tool
        .with_owned_tree_host(bridge, harness.child_session_id.clone(), false);
    let read = invoke_completed(
        &tool,
        json!({"intent":"inspect","target":"grandchild","message":"messages"}),
        child_inspection_ctx(&harness.child_session_id),
    );
    let ((), result) = tokio::join!(
        async {
            let request = tokio::time::timeout(std::time::Duration::from_secs(5), requests.recv())
                .await
                .expect("inspection reached the Host")
                .unwrap();
            assert_eq!(request.body["args"]["message"], "messages");
            request
                .reply
                .send(
                    json!({"error":"private detail; inspect logical child state before retrying"}),
                )
                .unwrap();
        },
        read
    );
    assert!(matches!(result, Err(ToolError::Execution(message))
        if message == "SubAgent messages inspection failed during the read. Wait for a state change or report the blocker."));
}

#[tokio::test]
async fn compact_chat_gives_the_same_routing_hint_for_unavailable_targets() {
    let h = build_test_harness_with_storage(None, None, true).await;
    let mut caller = Session::new("other-parent", "gpt-5");
    caller.set_project_id_meta("private-project");
    let mut worker = Session::new("private-worker", "gpt-5");
    worker.set_project_id_meta("private-project");
    h.storage.save_session(&caller).await.unwrap();
    h.storage.save_session(&worker).await.unwrap();

    let mut errors = Vec::new();
    for target in ["missing-child", &worker.id, &h.child_session_id] {
        let error = invoke_completed(
            &h.tool,
            json!({"intent":"chat","target":target,"message":"Continue the existing task."}),
            subagent_test_ctx(&caller.id, "wrong-route"),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(error.contains("direct Child"), "{error}");
        assert!(
            error.contains("project_manager_work followup_sessions"),
            "{error}"
        );
        assert!(error.contains("work_project_manager send"), "{error}");
        for private in [target, &caller.id, "private-project"] {
            assert!(!error.contains(private), "{error}");
        }
        errors.push(error);
    }
    assert!(errors.windows(2).all(|pair| pair[0] == pair[1]));
    for id in [&worker.id, &h.child_session_id] {
        assert_eq!(h.session_inbox.inspect(id).await.unwrap().pending, 0);
    }
}

#[tokio::test]
async fn compact_inspection_redacts_both_missing_and_foreign_children() {
    let harness = build_test_harness_with_storage(None, None, true).await;
    let outsider = Session::new("unrelated-root", "gpt-5");
    harness.storage.save_session(&outsider).await.unwrap();
    for target in ["missing-child", harness.child_session_id.as_str()] {
        for (query, name) in [
            ("diagnostics", "diagnostics"),
            (
                r#"{"view":"full_result","cursor":"private-cursor"}"#,
                "full_result",
            ),
        ] {
            let error = invoke_completed(
                &harness.tool,
                json!({"intent":"inspect","target":target,"message":query,
                    "model":"","reasoning_effort":null,"until":null,"write_paths":null}),
                child_inspection_ctx(&outsider.id),
            )
            .await
            .unwrap_err();
            assert!(
                matches!(error, ToolError::Execution(ref message)
                if message == &format!("SubAgent {name} inspection failed during the read access check. Check the target and caller scope before retrying.")),
                "{error}"
            );
        }
    }
}

#[tokio::test]
async fn compact_owned_inspection_correction_and_control_keep_one_logical_child() {
    let h = build_test_harness_with_storage(None, None, true).await;
    let mut child = h
        .storage
        .load_session(&h.child_session_id)
        .await
        .unwrap()
        .unwrap();
    child.metadata.insert(
        "external.agent_id".into(),
        "physical-worker-sentinel".into(),
    );
    child.set_last_run_error("physical-endpoint-sentinel");
    child.metadata_version += 1;
    h.storage.save_session(&child).await.unwrap();
    for query in [
        "overview".to_string(),
        "diagnostics".to_string(),
        "messages".to_string(),
        "result".to_string(),
        "error".to_string(),
    ] {
        let result = invoke_completed(
            &h.tool,
            json!({"intent":"inspect", "target":h.child_session_id, "message":query}),
            subagent_test_ctx(&h.parent_session_id, "compact-inspect"),
        )
        .await
        .unwrap();
        let payload: serde_json::Value = serde_json::from_str(&result.result).unwrap();
        assert_eq!(payload["actor_id"], h.child_session_id);
        assert!(!result.result.contains("physical-worker-sentinel"));
        assert!(!result.result.contains("physical-endpoint-sentinel"));
        assert!(serde_json::to_vec(&result).unwrap().len() <= 8192);
        if query == "diagnostics" {
            assert_eq!(payload["permission"]["available"], true);
            assert_eq!(payload["permission"]["status"], "none");
        }
        if query == "messages" {
            assert_eq!(payload["messages"].as_array().unwrap().len(), 3);
            assert_eq!(payload["messages"][1]["index"], 1);
            assert_eq!(
                payload["messages"][1]["content_preview"],
                "initial assignment"
            );
            assert_eq!(payload["messages"][2]["content_preview"], "initial answer");
            assert!(payload["next_cursor"].is_null());
        }
        if query == "result" {
            assert_eq!(payload["text"], "initial answer");
        }
    }
    let legacy = invoke_completed(
        &h.tool,
        json!({"action":"get", "child_session_id":h.child_session_id}),
        subagent_test_ctx(&h.parent_session_id, "legacy-inspect"),
    )
    .await
    .unwrap();
    let legacy: serde_json::Value = serde_json::from_str(&legacy.result).unwrap();
    assert_eq!(legacy["child_session_id"], h.child_session_id);
    assert_eq!(legacy["external_agent_id"], "physical-worker-sentinel");

    let foreign = Session::new("other-root", "gpt-5");
    h.storage.save_session(&foreign).await.unwrap();
    assert!(invoke_completed(
        &h.tool,
        json!({"intent":"inspect", "target":h.child_session_id}),
        subagent_test_ctx(&foreign.id, "foreign-inspect")
    )
    .await
    .is_err());
    let before = h
        .storage
        .load_session(&h.child_session_id)
        .await
        .unwrap()
        .unwrap();
    let rejection = invoke_completed(
        &h.tool,
        json!({"intent":"control", "target":h.child_session_id, "message":"cancel"}),
        subagent_test_ctx(&foreign.id, "foreign-cancel"),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        rejection.contains("cancel") && rejection.contains("direct child"),
        "{rejection}"
    );
    assert!(!rejection.contains(&h.child_session_id));
    let after = h
        .storage
        .load_session(&h.child_session_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::to_value(&after).unwrap(),
        serde_json::to_value(&before).unwrap()
    );
    let correction = "  Keep the same child 🪷\nDo not broaden the task.  ";
    h.activation
        .force_disposition(SessionActivationDisposition::ActiveNotified);
    let delivered = invoke_completed(
        &h.tool,
        json!({"target":h.child_session_id, "message":correction}),
        subagent_test_ctx(&h.parent_session_id, "compact-correction"),
    )
    .await
    .unwrap();
    let delivered: serde_json::Value = serde_json::from_str(&delivered.result).unwrap();
    assert_eq!(delivered["actor_id"], h.child_session_id);
    assert_eq!(delivered["observed_status"], "message_delivered_live");
    let claims = h.session_inbox.claim(&h.child_session_id, 1).await.unwrap();
    assert_eq!(claims.len(), 1);
    assert_eq!(
        claims[0].envelope.id.as_str(),
        delivered["delivery_message_id"].as_str().unwrap()
    );
    assert_eq!(
        claims[0].envelope.body,
        bamboo_domain::SessionMessageBody::Content(bamboo_domain::SessionMessageContent::text(
            correction
        ))
    );

    let cancelled = invoke_completed(
        &h.tool,
        json!({"intent":"control", "target":h.child_session_id, "message":"cancel"}),
        subagent_test_ctx(&h.parent_session_id, "compact-cancel"),
    )
    .await
    .unwrap();
    let cancelled: serde_json::Value = serde_json::from_str(&cancelled.result).unwrap();
    assert_eq!(cancelled["actor_id"], h.child_session_id);
    assert_eq!(cancelled["observed_status"], "completed");
    let port = Arc::new(WaitOrderPort::new(h.adapter.clone(), h.storage.clone()));
    port.skip_successful_enqueue.store(true, Ordering::SeqCst);
    let retry_tool = SubAgentTool::new(port.clone(), h.adapter.clone());
    let retried = invoke_completed(
        &retry_tool,
        json!({"intent":"control", "target":h.child_session_id, "message":"retry"}),
        subagent_test_ctx(&h.parent_session_id, "compact-retry"),
    )
    .await
    .unwrap();
    let retried: serde_json::Value = serde_json::from_str(&retried.result).unwrap();
    assert_eq!(retried["actor_id"], h.child_session_id);
    assert_eq!(retried["runtime_control"], "waiting_for_children");
    assert_eq!(
        port.last_admit_child_id.read().unwrap().as_deref(),
        Some(h.child_session_id.as_str())
    );
    assert_eq!(h.adapter.list_children(&h.parent_session_id).await.len(), 1);
    assert_eq!(
        h.storage
            .load_session(&h.child_session_id)
            .await
            .unwrap()
            .unwrap()
            .created_at,
        child.created_at
    );
}

#[tokio::test]
async fn compact_result_adapts_page_size_and_keeps_cursor_snapshot_checks() {
    let h = build_test_harness_with_storage(None, None, true).await;
    let mut child = h
        .storage
        .load_session(&h.child_session_id)
        .await
        .unwrap()
        .unwrap();
    let ordinary = "界".repeat(888);
    assert_eq!(ordinary.len(), 2664);
    child.add_message(Message::assistant(ordinary.clone(), None));
    child.set_last_run_status("completed");
    child.metadata_version += 1;
    h.storage.save_session(&child).await.unwrap();

    let result = invoke_completed(
        &h.tool,
        json!({"intent":"inspect", "target":h.child_session_id, "message":"result"}),
        subagent_test_ctx(&h.parent_session_id, "compact-result-single-page"),
    )
    .await
    .unwrap();
    assert!(serde_json::to_vec(&result).unwrap().len() <= 8192);
    let page: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    assert_eq!(page["text"], ordinary);
    assert!(page["next_cursor"].is_null());

    // Control characters expand when the projected result is JSON-encoded
    // twice. The compact read must reduce the page without losing content.
    let escaped = "\0".repeat(4096);
    child.add_message(Message::assistant(escaped.clone(), None));
    child.metadata_version += 1;
    h.storage.save_session(&child).await.unwrap();
    let mut cursor: Option<String> = None;
    let mut first_cursor: Option<String> = None;
    let mut result_message_id: Option<String> = None;
    let mut observed = String::new();
    for _ in 0..32 {
        let query = match &cursor {
            Some(value) => json!({"view":"result", "cursor":value}).to_string(),
            None => "result".to_string(),
        };
        let result = invoke_completed(
            &h.tool,
            json!({"intent":"inspect", "target":h.child_session_id, "message":query}),
            subagent_test_ctx(&h.parent_session_id, "compact-result-escaped-page"),
        )
        .await
        .unwrap();
        assert!(serde_json::to_vec(&result).unwrap().len() <= 8192);
        let page: serde_json::Value = serde_json::from_str(&result.result).unwrap();
        if result_message_id.is_none() {
            result_message_id = page["message_id"].as_str().map(str::to_owned);
        }
        assert_eq!(
            page["byte_start"].as_u64().unwrap() as usize,
            observed.len()
        );
        let text = page["text"].as_str().unwrap();
        assert!(!text.is_empty());
        observed.push_str(text);
        assert_eq!(page["byte_end"].as_u64().unwrap() as usize, observed.len());
        cursor = page["next_cursor"].as_str().map(str::to_owned);
        if first_cursor.is_none() {
            first_cursor = cursor.clone();
        }
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(observed, escaped);
    let first_cursor = first_cursor.expect("escaped result needs more than one page");
    let result_message_id = result_message_id.expect("result identifies its message");
    let wrong_result_query = json!({"view":"result", "cursor":first_cursor,
        "message_id":result_message_id})
    .to_string();
    assert!(invoke_completed(
        &h.tool,
        json!({"intent":"inspect", "target":h.child_session_id, "message":wrong_result_query}),
        subagent_test_ctx(&h.parent_session_id, "compact-result-disallows-message-id"),
    )
    .await
    .is_err());
    let message_query = json!({"view":"message", "message_id":result_message_id}).to_string();
    let first_message = invoke_completed(
        &h.tool,
        json!({"intent":"inspect", "target":h.child_session_id, "message":message_query}),
        subagent_test_ctx(&h.parent_session_id, "compact-message-first-page"),
    )
    .await
    .unwrap();
    let first_message: serde_json::Value = serde_json::from_str(&first_message.result).unwrap();
    let message_cursor = first_message["next_cursor"].as_str().unwrap();
    let next_query = json!({"view":"message", "message_id":result_message_id,
        "cursor":message_cursor})
    .to_string();
    let next_message = invoke_completed(
        &h.tool,
        json!({"intent":"inspect", "target":h.child_session_id, "message":next_query}),
        subagent_test_ctx(&h.parent_session_id, "compact-message-next-page"),
    )
    .await
    .unwrap();
    let next_message: serde_json::Value = serde_json::from_str(&next_message.result).unwrap();
    assert_eq!(next_message["byte_start"], first_message["byte_end"]);
    assert!(!next_message["text"].as_str().unwrap().is_empty());
    child.messages.last_mut().unwrap().content.push('x');
    child.metadata_version += 1;
    h.storage.save_session(&child).await.unwrap();
    let error = invoke_completed(
        &h.tool,
        json!({"intent":"inspect", "target":h.child_session_id,
            "message":json!({"view":"result", "cursor":first_cursor}).to_string()}),
        subagent_test_ctx(&h.parent_session_id, "compact-result-stale-cursor"),
    )
    .await;
    assert!(error.is_err());
}

#[tokio::test]
async fn compact_messages_pack_snapshot_pages_within_wire_and_token_limits() {
    use bamboo_compression::TokenCounter;
    let h = build_test_harness_with_storage(None, None, true).await;
    let mut child = h
        .storage
        .load_session(&h.child_session_id)
        .await
        .unwrap()
        .unwrap();
    for _ in 0..18 {
        child.add_message(Message::assistant("\\".repeat(600), None));
    }
    child.metadata_version += 1;
    h.storage.save_session(&child).await.unwrap();
    let counter = bamboo_compression::TiktokenTokenCounter::default();
    let mut sizes = vec![];
    for cap in [None, Some(512), Some(1)] {
        let total = child.messages.len();
        let mut index = 0;
        let mut cursor: Option<String> = None;
        loop {
            let query = cursor.as_ref().map_or_else(
                || "messages".to_string(),
                |cursor| json!({"view":"messages","cursor":cursor}).to_string(),
            );
            let id = "compact-snapshot";
            let result = bamboo_agent_core::tools::scope_tool_output_cap(
                &h.parent_session_id,
                id,
                cap,
                invoke_completed(
                    &h.tool,
                    json!({"intent":"inspect","target":h.child_session_id,"message":query}),
                    subagent_test_ctx(&h.parent_session_id, id),
                ),
            )
            .await;
            if cap == Some(1) {
                assert!(result
                    .unwrap_err()
                    .to_string()
                    .contains("max_tool_output_tokens"));
                break;
            }
            let result = result.unwrap();
            assert!(serde_json::to_vec(&result).unwrap().len() <= 8192);
            assert!(cap.is_none_or(|limit| counter.count_text(&result.result) <= limit));
            let page: serde_json::Value = serde_json::from_str(&result.result).unwrap();
            assert_eq!(page["snapshot_message_count"], total);
            let messages = page["messages"].as_array().unwrap();
            assert!(!messages.is_empty());
            if cursor.is_none() {
                sizes.push(messages.len());
                child.add_message(Message::assistant("late completion", None));
                child.metadata_version += 1;
                h.storage.save_session(&child).await.unwrap();
            }
            for preview in messages {
                assert_eq!(preview["index"], index);
                assert_eq!(preview["message_id"], child.messages[index].id);
                assert!(child.messages[index]
                    .content
                    .starts_with(preview["content_preview"].as_str().unwrap()));
                assert!(preview.get("tool_call_previews").is_none());
                index += 1;
            }
            cursor = page["next_cursor"].as_str().map(str::to_owned);
            if cursor.is_none() {
                assert_eq!(index, total);
                break;
            }
            assert!(index < total);
        }
    }
    assert!(sizes[0] > 3 && sizes[0] < 16, "{sizes:?}");
    assert!(sizes[1] >= 2 && sizes[1] < sizes[0], "{sizes:?}");
}

#[tokio::test]
async fn compact_result_respects_dispatch_output_budget_without_losing_content() {
    use bamboo_compression::TokenCounter;

    let h = build_test_harness_with_storage(None, None, true).await;
    let mut child = h
        .storage
        .load_session(&h.child_session_id)
        .await
        .unwrap()
        .unwrap();
    let text = "界🦀".repeat(400);
    child.add_message(Message::assistant(text.clone(), None));
    child.set_last_run_status("completed");
    child.metadata_version += 1;
    h.storage.save_session(&child).await.unwrap();

    let mut cursor: Option<String> = None;
    let mut observed = String::new();
    let counter = bamboo_compression::TiktokenTokenCounter::default();
    for _ in 0..256 {
        let query = cursor.as_ref().map_or_else(
            || "result".to_string(),
            |cursor| json!({"view":"result", "cursor":cursor}).to_string(),
        );
        let call_id = "compact-result-capped";
        let result = bamboo_agent_core::tools::scope_tool_output_cap(
            &h.parent_session_id,
            call_id,
            Some(512),
            invoke_completed(
                &h.tool,
                json!({"intent":"inspect", "target":h.child_session_id, "message":query}),
                subagent_test_ctx(&h.parent_session_id, call_id),
            ),
        )
        .await
        .unwrap();
        assert!(counter.count_text(&result.result) <= 512);
        let page: serde_json::Value = serde_json::from_str(&result.result).unwrap();
        assert_eq!(
            page["byte_start"].as_u64().unwrap() as usize,
            observed.len()
        );
        let fragment = page["text"].as_str().unwrap();
        assert!(!fragment.is_empty());
        observed.push_str(fragment);
        cursor = page["next_cursor"].as_str().map(str::to_owned);
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(observed, text);

    let call_id = "compact-result-tiny-cap";
    let error = bamboo_agent_core::tools::scope_tool_output_cap(
        &h.parent_session_id,
        call_id,
        Some(16),
        invoke_completed(
            &h.tool,
            json!({"intent":"inspect", "target":h.child_session_id, "message":"result"}),
            subagent_test_ctx(&h.parent_session_id, call_id),
        ),
    )
    .await
    .unwrap_err();
    assert!(error
        .to_string()
        .contains("increase max_tool_output_tokens"));
}

#[tokio::test]
async fn compact_tree_bounds_owned_observations_without_physical_identity() {
    let h = build_test_harness_with_storage(None, None, true).await;
    for n in 0..35 {
        let child = Session::new_child(
            format!("tree-child-{n}"),
            h.parent_session_id.clone(),
            "gpt-5",
            "Tree child",
        );
        h.storage.save_session(&child).await.unwrap();
    }
    let foreign = Session::new("foreign-root", "gpt-5");
    h.storage.save_session(&foreign).await.unwrap();
    let foreign_child = Session::new_child("foreign-child", foreign.id, "gpt-5", "Not owned");
    h.storage.save_session(&foreign_child).await.unwrap();
    let result = invoke_completed(
        &h.tool,
        json!({"intent":"inspect"}),
        subagent_test_ctx(&h.parent_session_id, "compact-tree"),
    )
    .await
    .unwrap();
    let payload: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    assert_eq!(payload["actor_id"], h.parent_session_id);
    assert_eq!(payload["truncated"], true);
    let nodes = payload["nodes"].as_array().unwrap();
    assert!(nodes.len() <= 32);
    assert_eq!(nodes[0]["actor_id"], h.parent_session_id);
    assert!(nodes
        .iter()
        .skip(1)
        .all(|node| node["parent_actor_id"] == h.parent_session_id));
    assert!(nodes
        .iter()
        .all(|node| node.get("parent_actor_id").is_some()));
    assert!(!result.result.contains("foreign-child"));
    assert!(serde_json::to_vec(&result).unwrap().len() <= 8192);
}

#[tokio::test]
async fn compact_child_tree_reads_only_its_durable_owned_subtree() {
    let h = build_test_harness_with_storage(None, None, true).await;
    let child = h
        .storage
        .load_session(&h.child_session_id)
        .await
        .unwrap()
        .unwrap();
    let sibling = Session::new_child("tree-sibling", &h.parent_session_id, "gpt-5", "Sibling");
    let grandchild = Session::new_child_of("tree-grandchild", &child, "gpt-5", "Grandchild");
    let great_grandchild = Session::new_child_of(
        "tree-great-grandchild",
        &grandchild,
        "gpt-5",
        "Great grandchild",
    );
    for session in [&sibling, &grandchild, &great_grandchild] {
        h.storage.save_session(session).await.unwrap();
    }

    let result = invoke_completed(
        &h.tool,
        json!({"intent":"inspect"}),
        subagent_test_ctx(&child.id, "child-owned-tree"),
    )
    .await
    .unwrap();
    let payload: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    assert_eq!(payload["actor_id"], child.id);
    let nodes = payload["nodes"].as_array().unwrap();
    let actor_ids = nodes
        .iter()
        .map(|node| node["actor_id"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        actor_ids,
        ["child-session", "tree-grandchild", "tree-great-grandchild"]
    );
    assert_eq!(nodes[0]["parent_actor_id"], serde_json::Value::Null);
    assert_eq!(nodes[1]["parent_actor_id"], child.id);
    assert_eq!(nodes[2]["depth"], 2);
    assert!(!result.result.contains("tree-sibling"));
    assert!(!result.result.contains(&h.parent_session_id));

    let root_result = invoke_completed(
        &h.tool,
        json!({"intent":"inspect"}),
        subagent_test_ctx(&h.parent_session_id, "root-full-tree"),
    )
    .await
    .unwrap();
    let root_payload: serde_json::Value = serde_json::from_str(&root_result.result).unwrap();
    let root_ids = root_payload["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|node| node["actor_id"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert!(root_ids.contains(&"tree-sibling"));
    assert!(root_ids.contains(&"tree-great-grandchild"));
}

async fn write_tree_runtime_fixture(h: &TestHarness, session: &Session) {
    // A forged or stale index/runtime pair cannot be produced by a normal
    // save: Storage rejects immutable Child lineage and Project changes. Put
    // the bad durable runtime snapshot on disk to exercise the read boundary.
    let entry = h
        .adapter
        .session_store
        .get_index_entry(&session.id)
        .await
        .unwrap();
    let path = h
        .adapter
        .session_store
        .bamboo_home_dir()
        .join(entry.rel_path)
        .join("runtime.json");
    tokio::fs::write(path, serde_json::to_vec(session).unwrap())
        .await
        .unwrap();
}

#[tokio::test]
async fn compact_child_tree_rejects_project_and_root_spoofing() {
    let h = build_test_harness_with_storage(None, None, true).await;
    let mut root = Session::new("tree-project-root", "gpt-5");
    root.set_project_id_meta("project-a");
    h.storage.save_session(&root).await.unwrap();
    let mut child = Session::new_child_of("tree-project-parent", &root, "gpt-5", "Scoped");
    child.set_project_id_meta("project-a");
    h.storage.save_session(&child).await.unwrap();
    let mut grandchild = Session::new_child_of("tree-project-child", &child, "gpt-5", "Scoped");
    grandchild.set_project_id_meta("project-a");
    h.storage.save_session(&grandchild).await.unwrap();
    let child_id = child.id.clone();
    let inspect = || {
        invoke_completed(
            &h.tool,
            json!({"intent":"inspect"}),
            subagent_test_ctx(&child_id, "child-tree-scope"),
        )
    };
    assert!(inspect().await.is_ok());

    grandchild.set_project_id_meta("project-b");
    write_tree_runtime_fixture(&h, &grandchild).await;
    assert!(inspect().await.is_err());
    grandchild.set_project_id_meta("project-a");
    grandchild.root_session_id = "foreign-root".into();
    write_tree_runtime_fixture(&h, &grandchild).await;
    assert!(inspect().await.is_err());
    grandchild.root_session_id = root.id.clone();
    write_tree_runtime_fixture(&h, &grandchild).await;

    child.set_project_id_meta("project-b");
    write_tree_runtime_fixture(&h, &child).await;
    assert!(inspect().await.is_err());
    child.set_project_id_meta("project-a");
    write_tree_runtime_fixture(&h, &child).await;
    child
        .metadata
        .insert("project_id".into(), "project-b".into());
    write_tree_runtime_fixture(&h, &child).await;
    assert!(inspect().await.is_err());
}

#[tokio::test]
async fn compact_child_tree_cursor_rejects_recreated_descendant() {
    let h = build_test_harness_with_storage(None, None, true).await;
    let child = h
        .storage
        .load_session(&h.child_session_id)
        .await
        .unwrap()
        .unwrap();
    let mut descendants = Vec::new();
    for index in 0..35 {
        let grandchild = Session::new_child_of(
            format!("tree-page-{index:02}"),
            &child,
            "gpt-5",
            "Same title",
        );
        h.storage.save_session(&grandchild).await.unwrap();
        descendants.push(grandchild);
    }
    let first = invoke_completed(
        &h.tool,
        json!({"intent":"inspect"}),
        subagent_test_ctx(&child.id, "child-tree-first-page"),
    )
    .await
    .unwrap();
    let payload: serde_json::Value = serde_json::from_str(&first.result).unwrap();
    assert!(payload["nodes"].as_array().unwrap().len() <= 32);
    let cursor = payload["next_cursor"].as_str().unwrap().to_owned();
    let page = |cursor: &str| {
        invoke_completed(
            &h.tool,
            json!({"intent":"inspect", "message":json!({"view":"tree", "cursor":cursor}).to_string()}),
            subagent_test_ctx(&child.id, "child-tree-next-page"),
        )
    };
    assert!(page(&cursor).await.is_ok());

    descendants[0].created_at += chrono::Duration::seconds(1);
    write_tree_runtime_fixture(&h, &descendants[0]).await;
    assert!(page(&cursor).await.is_err());
}

async fn required_result_harness() -> (
    TestHarness,
    Session,
    Session,
    bamboo_domain::ChildContextBinding,
) {
    let harness = build_test_harness_with_storage(None, None, true).await;
    let mut parent = harness
        .storage
        .load_session(&harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    let mut user = Message::user("Do not expand scope");
    user.id = "required-source".into();
    let mut background = Message::assistant("optional facts", None);
    background.id = "optional-source".into();
    parent.messages.extend([user, background]);
    harness.storage.save_session(&parent).await.unwrap();
    let packet = bamboo_domain::ChildContextPacket {
        version: 1,
        objective: "Report bounded result".into(),
        constraints: vec![],
        acceptance: vec!["Return the strict report".into()],
        non_goals: vec![],
        necessary_user_instructions: vec![],
        recorded_decisions: vec![],
        source_user_message_ids: vec!["required-source".into()],
        background_message_ids: vec!["optional-source".into()],
    };
    let mut child = harness
        .storage
        .load_session(&harness.child_session_id)
        .await
        .unwrap()
        .unwrap();
    let resolved = packet.resolve(&parent, "Produce report").unwrap();
    let binding = bamboo_domain::ChildContextBinding::new(
        &parent,
        &child.id,
        resolved.required_brief.clone(),
        resolved,
    )
    .unwrap();
    binding.install(&mut child).unwrap();
    child.messages = vec![
        Message::system("Child"),
        binding.assignment_message(),
        Message::assistant(child_report_fixture().to_string(), None),
    ];
    child.set_last_run_status("completed");
    harness.storage.save_session(&child).await.unwrap();
    (harness, parent, child, binding)
}
fn result_args(child: &Session, binding: &bamboo_domain::ChildContextBinding) -> serde_json::Value {
    json!({"action":"get","child_session_id":child.id,"view":"typed_result",
        "expected_child_created_at":child.created_at,"expected_assignment_sha256":binding.assignment_sha256})
}
fn result_files(directory: &std::path::Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
    fn visit(path: &std::path::Path, result: &mut std::collections::BTreeMap<PathBuf, Vec<u8>>) {
        for entry in std::fs::read_dir(path).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                visit(&path, result);
            } else if path
                .extension()
                .is_some_and(|extension| extension == "json")
            {
                result.insert(path.clone(), std::fs::read(path).unwrap());
            }
        }
    }
    let mut result = Default::default();
    visit(directory, &mut result);
    result
}
async fn assert_result_unavailable(h: &TestHarness, args: serde_json::Value, reason: &str) {
    let directory = h.workspace_path.parent().unwrap().join("sessions");
    let before = result_files(&directory);
    let result = invoke_completed(&h.tool, args, child_inspection_ctx(&h.parent_session_id))
        .await
        .unwrap();
    assert!(serde_json::to_vec(&result).unwrap().len() <= 8192);
    let value: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    assert_eq!(value["available"], false);
    assert_eq!(value["reason"], reason);
    assert!(value.get("child_report").is_none());
    assert!(value.get("result_sha256").is_none());
    assert!(value.get("child_status").is_none());
    assert_eq!(result_files(&directory), before);
}

#[tokio::test]
async fn malformed_child_report_diagnostics_reach_direct_inspection() {
    let (h, parent, mut child, binding) = required_result_harness().await;
    let report = child_report_fixture();
    let mut missing = report.clone();
    missing.as_object_mut().unwrap().remove("summary");
    let mut wrong = report.clone();
    wrong["summary"] = json!({"UNTRUSTED_FIELD":"UNTRUSTED_TEXT"});
    let mut hash = report.clone();
    hash["reported_evidence"][0]["sha256"] = json!("UNTRUSTED_HASH");
    let mut unknown = report.clone();
    unknown["UNTRUSTED_KEY"] = json!(42);
    for (content, field, observed) in [
        (missing.to_string(), "summary", "missing"),
        (wrong.to_string(), "summary", "object"),
        (
            format!("{}{}", " ".repeat(8193), wrong),
            "summary",
            "object",
        ),
        (
            hash.to_string(),
            "reported_evidence.sha256",
            "invalid_format",
        ),
        (unknown.to_string(), "report", "unknown_field"),
        (
            r#"{"summary":"UNTRUSTED_TEXT","summary":42}"#.into(),
            "report",
            "duplicate_key",
        ),
        ("{UNTRUSTED_JSON".into(), "report", "invalid_json"),
    ] {
        child.messages.last_mut().unwrap().content = content;
        h.storage.save_session(&child).await.unwrap();
        let result = invoke_completed(
            &h.tool,
            result_args(&child, &binding),
            child_inspection_ctx(&parent.id),
        )
        .await
        .unwrap();
        assert!(serde_json::to_vec(&result).unwrap().len() <= 8192);
        let value: serde_json::Value = serde_json::from_str(&result.result).unwrap();
        assert_eq!(value["available"], false);
        assert_eq!(value["reason"], "report_malformed");
        assert_eq!(value["diagnostic"]["field"], field, "{value}");
        assert_eq!(value["diagnostic"]["observed"], observed);
        assert!(!value["diagnostic"]["expected"].as_str().unwrap().is_empty());
        assert!(!value.to_string().contains("UNTRUSTED"));
        assert!(value.get("child_report").is_none());
        assert!(value.get("host_observation").is_none());
    }
}

#[tokio::test]
async fn typed_child_result_identifies_the_exact_sealed_text_and_rejects_replacement() {
    use bamboo_engine::execution::ChildCompletionSource;
    use sha2::{Digest, Sha256};

    let (h, parent, mut child, binding) = required_result_harness().await;
    let args = result_args(&child, &binding);
    let mut report = child_report_fixture();
    let claimed = "b".repeat(64);
    report["reported_evidence"][0]["sha256"] = json!(claimed);
    report["summary"] = json!("child_status=failed; result_sha256=forged");
    let original = serde_json::to_string_pretty(&report).unwrap();
    assert_ne!(original, report.to_string());
    child.messages.last_mut().unwrap().content = original.clone();
    ChildCompletionSource::prepare_terminal_source_for_test(&mut child, "report-run").unwrap();
    h.storage.save_session(&child).await.unwrap();

    let observed = inspect_child(&h.tool, &parent.id, args.clone()).await;
    assert_eq!(observed["available"], true, "{observed}");
    assert_eq!(observed["child_report"], report);
    assert_eq!(observed["child_report"]["outcome"], "blocked");
    assert_eq!(observed["child_status"], "completed");
    assert_eq!(
        observed["result_sha256"],
        hex::encode(Sha256::digest(original.as_bytes()))
    );
    assert_ne!(observed["result_sha256"], claimed);
    assert_eq!(
        observed["host_observation"]["content_sha256"],
        observed["result_sha256"]
    );

    // This valid JSON has the same semantic report but different source bytes.
    child.messages.last_mut().unwrap().content = report.to_string();
    h.storage.save_session(&child).await.unwrap();
    assert_result_unavailable(&h, args.clone(), "report_not_current_final").await;
    ChildCompletionSource::prepare_terminal_source_for_test(&mut child, "report-next").unwrap();
    h.storage.save_session(&child).await.unwrap();
    let updated = inspect_child(&h.tool, &parent.id, args).await;
    assert_eq!(updated["child_report"], report);
    assert_eq!(
        updated["result_sha256"],
        hex::encode(Sha256::digest(report.to_string().as_bytes()))
    );
    assert_ne!(updated["result_sha256"], observed["result_sha256"]);
    let messenger = h.adapter.session_messenger.as_ref().unwrap();
    assert!(
        messenger.metrics().child_result_availability().is_empty(),
        "repeated direct inspection must not count as a new delivery"
    );
}

#[tokio::test]
async fn typed_child_result_preserves_only_current_bounded_prose() {
    let (h, _, mut child, binding) = required_result_harness().await;
    let args = result_args(&child, &binding);
    let text = "  检查完成 🪷\nA \"claim\" with a backslash \\ and a trailing space. ";
    child.add_message(Message::assistant(text, None));
    h.storage.save_session(&child).await.unwrap();
    let value = inspect_child(&h.tool, &h.parent_session_id, args.clone()).await;
    assert_eq!(value["available"], true);
    assert_eq!(value["format"], "unstructured");
    assert_eq!(value["child_text"], text);
    assert!(value.get("child_report").is_none());
    assert_eq!(value["host_observation"]["last_run_status"], "completed");
    assert_eq!(
        value["host_observation"]["assignment_sha256"],
        binding.assignment_sha256
    );
    assert_eq!(
        value["host_observation"]["content_sha256"],
        hex::encode(<sha2::Sha256 as sha2::Digest>::digest(text.as_bytes()))
    );

    child.add_message(Message::assistant("quoted \"".repeat(800), None));
    assert!(child.messages.last().unwrap().content.len() < 8192);
    h.storage.save_session(&child).await.unwrap();
    assert_result_unavailable(&h, args, "result_budget_exceeded").await;
}

#[tokio::test]
async fn typed_child_result_rejects_latest_nonfinal_without_older_winner() {
    let (h, _, child, binding) = required_result_harness().await;
    let args = result_args(&child, &binding);
    let value = inspect_child(&h.tool, &h.parent_session_id, args.clone()).await;
    assert_eq!(value["child_report"]["outcome"], "blocked");
    assert_eq!(value["host_observation"]["last_run_status"], "completed");
    for variant in 0..10 {
        let mut changed = child.clone();
        match variant {
            0 => changed.add_message(Message::assistant("{\"version\":1,", None)),
            1 => changed.add_message(Message::user("Later task")),
            2 => {
                changed.messages.last_mut().unwrap().phase =
                    Some(bamboo_domain::MessagePhase::Commentary)
            }
            3 => changed.messages.last_mut().unwrap().compressed = true,
            4 => changed.messages.last_mut().unwrap().compressed_by_event_id = Some("event".into()),
            5 => changed.messages.last_mut().unwrap().compression_level = 1,
            6 => changed.set_last_run_status("running"),
            7 => changed.set_last_run_status("error"),
            8 => {
                changed.messages.last_mut().unwrap().content_parts =
                    Some(vec![serde_json::from_value(
                        json!({"type":"text","text":"extra"}),
                    )
                    .unwrap()])
            }
            _ => {
                changed.messages.last_mut().unwrap().tool_calls =
                    Some(vec![bamboo_agent_core::tools::ToolCall {
                        id: "call".into(),
                        tool_type: "function".into(),
                        function: bamboo_agent_core::tools::FunctionCall {
                            name: "Read".into(),
                            arguments: "{}".into(),
                        },
                    }])
            }
        }
        h.storage.save_session(&changed).await.unwrap();
        assert_result_unavailable(
            &h,
            args.clone(),
            if variant == 0 {
                "report_malformed"
            } else {
                "report_not_current_final"
            },
        )
        .await;
    }
    let mut changed = child.clone();
    changed.messages.retain(|m| m.role != Role::Assistant);
    h.storage.save_session(&changed).await.unwrap();
    assert_result_unavailable(&h, args, "report_absent").await;
}

#[tokio::test]
async fn typed_child_result_checks_authority_selectors_and_durable_context() {
    let (h, parent, child, binding) = required_result_harness().await;
    let args = result_args(&child, &binding);
    for view in ["result_binding", "typed_result"] {
        let foreign = invoke_completed(
            &h.tool,
            json!({"action":"get","child_session_id":child.id,"view":view,
            "expected_assignment_sha256":"malformed"}),
            child_inspection_ctx("foreign-root"),
        )
        .await
        .unwrap_err();
        assert!(foreign.to_string().contains("does not belong to parent"));
    }
    let nested = Session::new_child_of("result-nested", &parent, "model", "nested");
    let grandchild = Session::new_child_of("result-grandchild", &nested, "model", "grandchild");
    h.storage.save_session(&nested).await.unwrap();
    h.storage.save_session(&grandchild).await.unwrap();
    assert!(invoke_completed(
        &h.tool,
        json!({"action":"get","child_session_id":grandchild.id,"view":"typed_result",
        "expected_child_created_at":"bad"}),
        child_inspection_ctx(&parent.id)
    )
    .await
    .unwrap_err()
    .to_string()
    .contains("does not belong to parent"));
    for bad in [
        json!({}),
        json!({"expected_child_created_at":"bad","expected_assignment_sha256":"a".repeat(64)}),
        json!({"expected_child_created_at":child.created_at,"expected_assignment_sha256":"A".repeat(64)}),
        json!({"expected_child_created_at":child.created_at,"expected_assignment_sha256":binding.assignment_sha256,"cursor":null}),
        json!({"expected_child_created_at":child.created_at,"expected_assignment_sha256":binding.assignment_sha256,"parent_session_id":parent.id}),
    ] {
        let mut input = json!({"action":"get","child_session_id":child.id,"view":"typed_result"});
        input
            .as_object_mut()
            .unwrap()
            .extend(bad.as_object().unwrap().clone());
        assert!(
            invoke_completed(&h.tool, input, child_inspection_ctx(&parent.id))
                .await
                .is_err()
        );
    }
    let mut wrong = args.clone();
    wrong["expected_child_created_at"] = json!(child.created_at + chrono::Duration::nanoseconds(1));
    assert_result_unavailable(&h, wrong, "stale_result_selector").await;
    wrong = args.clone();
    wrong["expected_assignment_sha256"] = json!("a".repeat(64));
    assert_result_unavailable(&h, wrong, "stale_result_selector").await;
    let discovered = inspect_child(
        &h.tool,
        &parent.id,
        json!({"action":"get","child_session_id":child.id,"view":"result_binding"}),
    )
    .await;
    assert_eq!(discovered["assignment_sha256"], binding.assignment_sha256);
    assert_eq!(discovered["child_created_at"], json!(child.created_at));
    // Explicit trusted Store fault injection. Inspect must never repair it.
    let runtime = h
        .workspace_path
        .parent()
        .unwrap()
        .join("sessions")
        .join(&parent.id)
        .join("children")
        .join(&child.id)
        .join("runtime.json");
    let original = std::fs::read(&runtime).unwrap();
    for (key, value, reason) in [
        (
            "child.context_packet.binding.v1",
            json!("corrupt"),
            "result_binding_invalid",
        ),
        ("lifecycle", json!("resident"), "typed_result_unsupported"),
        ("project_id", json!("bad/path"), "stale_parent_context"),
        ("project_id", json!("other-project"), "stale_parent_context"),
    ] {
        let mut raw: serde_json::Value = serde_json::from_slice(&original).unwrap();
        raw["metadata"][key] = value;
        std::fs::write(&runtime, serde_json::to_vec(&raw).unwrap()).unwrap();
        assert_result_unavailable(&h, args.clone(), reason).await;
    }
    std::fs::write(&runtime, &original).unwrap();
    for variant in 0..6 {
        let mut changed = parent.clone();
        match variant {
            0 | 1 => changed.messages[variant].content.push('!'),
            2 | 3 => {
                changed.messages.remove(variant - 2);
            }
            _ => changed.messages.push(parent.messages[variant - 4].clone()),
        }
        h.storage.save_session(&changed).await.unwrap();
        assert_result_unavailable(&h, args.clone(), "stale_parent_context").await;
    }
    h.storage.save_session(&parent).await.unwrap();
    let mut raw: serde_json::Value = serde_json::from_slice(&original).unwrap();
    raw["created_at"] = json!(child.created_at + chrono::Duration::nanoseconds(1));
    std::fs::write(&runtime, serde_json::to_vec(&raw).unwrap()).unwrap();
    assert_result_unavailable(&h, args.clone(), "stale_result_selector").await;
    for key in ["spawn_depth", "root_session_id"] {
        let mut raw: serde_json::Value = serde_json::from_slice(&original).unwrap();
        raw[key] = if key == "spawn_depth" {
            json!(child.spawn_depth + 1)
        } else {
            json!("foreign-root")
        };
        std::fs::write(&runtime, serde_json::to_vec(&raw).unwrap()).unwrap();
        assert_result_unavailable(&h, args.clone(), "stale_parent_context").await;
    }
    std::fs::write(&runtime, &original).unwrap();
    // A coherent trusted replacement binding is still stale against the actual parent.
    for variant in 0..2 {
        use sha2::{Digest, Sha256};
        let mut wrong_binding = binding.clone();
        if variant == 0 {
            wrong_binding.payload.parent_created_at += chrono::Duration::nanoseconds(1);
        } else {
            wrong_binding
                .payload
                .sources
                .push(binding.payload.sources[0].clone());
        }
        let mut digest = Sha256::new();
        digest.update(b"bamboo/immutable-child-assignment/v1\0");
        digest.update(serde_json::to_vec(&wrong_binding.payload).unwrap());
        wrong_binding.assignment_sha256 = hex::encode(digest.finalize());
        let mut changed = child.clone();
        wrong_binding.install(&mut changed).unwrap();
        changed.messages[1] = wrong_binding.assignment_message();
        h.storage.save_session(&changed).await.unwrap();
        assert_result_unavailable(
            &h,
            result_args(&changed, &wrong_binding),
            "stale_parent_context",
        )
        .await;
    }
    h.storage.save_session(&child).await.unwrap();
    let mut changed = child.clone();
    let assignment = changed
        .messages
        .iter_mut()
        .find(|m| m.id == binding.assignment_message().id)
        .unwrap();
    assignment.content.push('!');
    h.storage.save_session(&changed).await.unwrap();
    assert_result_unavailable(&h, args.clone(), "result_binding_invalid").await;
    let main = runtime.with_file_name("session.json");
    let original_main = std::fs::read(&main).unwrap();
    std::fs::write(&main, b"not JSON").unwrap();
    assert!(
        invoke_completed(&h.tool, args.clone(), child_inspection_ctx(&parent.id))
            .await
            .unwrap_err()
            .to_string()
            .contains("failed to load child")
    );
    std::fs::write(&main, &original_main).unwrap();
    // A real same-ID recreation has coherent Main/Runtime birth, but cannot win an old selector.
    h.storage.delete_session(&child.id).await.unwrap();
    let mut replacement = Session::new_child_of(&child.id, &parent, "gpt-5", "replacement");
    assert_ne!(replacement.created_at, child.created_at);
    binding.install(&mut replacement).unwrap();
    replacement.messages = vec![
        binding.assignment_message(),
        Message::assistant(child_report_fixture().to_string(), None),
    ];
    replacement.set_last_run_status("completed");
    h.storage.save_session(&replacement).await.unwrap();
    assert_result_unavailable(&h, args.clone(), "stale_result_selector").await;
    h.storage.delete_session(&parent.id).await.unwrap();
    h.storage
        .recreate_root_session(&parent.id, "model")
        .await
        .unwrap();
    assert!(
        invoke_completed(&h.tool, args, child_inspection_ctx(&parent.id))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn typed_child_result_recovers_one_large_structured_answer_only_for_its_parent() {
    let (h, parent, mut child, binding) = required_result_harness().await;
    let mut report = child_report_fixture();
    report["proposals"] = json!(vec!["🪷".repeat(250); 16]);
    report["open_decisions"] = json!(vec!["quoted \"claim\"".repeat(64); 5]);
    let text = report.to_string();
    assert!((20 * 1024..32 * 1024).contains(&text.len()));
    child.messages.last_mut().unwrap().content = text.clone();
    h.storage.save_session(&child).await.unwrap();
    let selectors = result_args(&child, &binding);
    let preview = inspect_child(&h.tool, &parent.id, selectors.clone()).await;
    assert_eq!(preview["available"], true, "{preview}");
    assert_eq!(preview["format"], "structured");
    assert_eq!(preview["truncated"], true);
    assert_eq!(preview["total_bytes"], text.len());
    assert!(preview.get("child_report").is_none());
    let call = preview["inspect"].clone();
    let full = inspect_child(&h.tool, &parent.id, call.clone()).await;
    assert_eq!(full["text"], text);
    assert_eq!(full["child_status"], "completed");
    assert_eq!(
        full["result_sha256"],
        hex::encode(<sha2::Sha256 as sha2::Digest>::digest(text.as_bytes()))
    );
    assert_eq!(full["result_sha256"], preview["result_sha256"]);
    assert_eq!(full["truncated"], false);
    assert!(full.get("next_cursor").is_none());
    assert!(invoke_completed(
        &h.tool,
        call.clone(),
        child_inspection_ctx("foreign-parent")
    )
    .await
    .is_err());

    let call_id = "bounded-full-result";
    let error = bamboo_agent_core::tools::scope_tool_output_cap(
        &parent.id,
        call_id,
        Some(64),
        invoke_completed(
            &h.tool,
            call.clone(),
            subagent_test_ctx(&parent.id, call_id),
        ),
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("max_tool_output_tokens"),
        "{error}"
    );

    // Neither a replacement message with the same bytes nor new content
    // under the original ID can satisfy a cursor for the previous answer.
    for replace_id in [false, true] {
        let mut changed = child.clone();
        let message = changed.messages.last_mut().unwrap();
        if replace_id {
            message.id = "replacement-message".into();
        } else {
            message.content.push(' ');
        }
        h.storage.save_session(&changed).await.unwrap();
        let stale = inspect_child(&h.tool, &parent.id, call.clone()).await;
        assert_eq!(stale["available"], false);
        assert_eq!(stale["reason"], "stale_result_selector");
        assert!(stale.get("result_sha256").is_none());
        assert!(stale.get("text").is_none());
    }
    child.messages.last_mut().unwrap().content = "x".repeat(32 * 1024 + 1);
    h.storage.save_session(&child).await.unwrap();
    assert_result_unavailable(&h, selectors, "result_budget_exceeded").await;
    let over = inspect_child(&h.tool, &parent.id, call).await;
    assert_eq!(over["available"], false);
    assert!(over.get("text").is_none());
}

#[tokio::test]
async fn typed_child_result_excerpts_preserve_utf8_and_escaped_wire_limits() {
    let (h, parent, mut child, binding) = required_result_harness().await;
    let text = format!("a{}{}", "🪷".repeat(5000), "\0".repeat(190));
    child.messages.last_mut().unwrap().content = text.clone();
    h.storage.save_session(&child).await.unwrap();
    let result = invoke_completed(
        &h.tool,
        result_args(&child, &binding),
        child_inspection_ctx(&parent.id),
    )
    .await
    .unwrap();
    assert!(serde_json::to_vec(&result).unwrap().len() <= 8192);
    let preview: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    let ranges = preview["kept_ranges"].as_array().unwrap();
    for (range, field) in ranges.iter().zip(["head", "tail"]) {
        let start = range[0].as_u64().unwrap() as usize;
        let end = range[1].as_u64().unwrap() as usize;
        assert_eq!(preview[field], &text[start..end]);
    }
    let full = inspect_child(&h.tool, &parent.id, preview["inspect"].clone()).await;
    assert_eq!(full["text"], text);
}

#[tokio::test]
async fn typed_child_result_enforces_actual_double_escaped_tool_budget() {
    let (h, _, child, binding) = required_result_harness().await;
    let args = result_args(&child, &binding);
    let base = inspect_child(&h.tool, &h.parent_session_id, args.clone()).await;
    let mut last_valid = 0;
    let mut double_escaped_rejected = false;
    for count in (1..1001).step_by(16) {
        let mut report = child_report_fixture();
        report["proposals"] = json!(vec!["\"".repeat(count); 3]);
        assert!(report.to_string().len() <= 8192);
        let mut changed = child.clone();
        changed.messages.last_mut().unwrap().content = report.to_string();
        h.storage.save_session(&changed).await.unwrap();
        let result = invoke_completed(
            &h.tool,
            args.clone(),
            child_inspection_ctx(&h.parent_session_id),
        )
        .await
        .unwrap();
        let bytes = serde_json::to_vec(&result).unwrap();
        assert!(bytes.len() <= 8192);
        let value: serde_json::Value = serde_json::from_str(&result.result).unwrap();
        if value["available"] == true {
            last_valid = bytes.len();
        } else {
            assert_eq!(value["reason"], "result_budget_exceeded");
            let mut candidate = base.clone();
            candidate["child_report"] = report;
            assert!(
                candidate.to_string().len() <= 8192,
                "first compact JSON layer fits"
            );
            let unbounded = ToolResult {
                success: true,
                result: candidate.to_string(),
                display_preference: Some("Collapsible".into()),
                images: vec![],
            };
            assert!(serde_json::to_vec(&unbounded).unwrap().len() > 8192);
            double_escaped_rejected = true;
            break;
        }
    }
    assert!(
        last_valid >= 7900,
        "near-boundary valid actual ToolResult: {last_valid}"
    );
    assert!(double_escaped_rejected);
    let h = build_test_harness_with_storage(None, None, true).await;
    assert_result_unavailable(
        &h,
        json!({"action":"get","child_session_id":h.child_session_id,"view":"result_binding"}),
        "typed_result_unsupported",
    )
    .await;
    for view in ["overview", "messages", "message", "result", "error"] {
        assert!(invoke_completed(
            &h.tool,
            json!({"action":"get","child_session_id":h.child_session_id,"view":view,
            "expected_assignment_sha256":null}),
            child_inspection_ctx(&h.parent_session_id)
        )
        .await
        .is_err());
    }
}
