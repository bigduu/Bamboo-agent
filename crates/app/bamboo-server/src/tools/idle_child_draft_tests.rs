use super::{
    build_test_harness_with_storage, subagent_test_ctx, ChildSessionAdapter, Message, Session,
    SessionStoreV2, Storage, SubAgentTool, TestHarness, ToolCtx, ToolError, ToolOutcome,
};
use bamboo_agent_core::tools::{context::AssistantToolCallBatch, SharedTool, ToolRegistry};
use bamboo_domain::{FunctionCall, IdleChildDraftCall, ToolCall};
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Arc, time::Duration};

struct DraftFixture {
    harness: TestHarness,
    ctx: DraftInvocation,
    args: Value,
    child_id: String,
    main: PathBuf,
}

#[derive(Clone)]
struct DraftInvocation {
    ctx: ToolCtx,
    call_batch: AssistantToolCallBatch,
    assistant_id: String,
}

impl DraftInvocation {
    async fn checkpoint(harness: &TestHarness, args: &Value) -> (Self, String) {
        Self::checkpoint_call(
            harness,
            &harness.parent_session_id,
            args,
            "SubAgent",
            args.to_string(),
        )
        .await
    }

    async fn checkpoint_call(
        harness: &TestHarness,
        parent_id: &str,
        args: &Value,
        name: &str,
        arguments: String,
    ) -> (Self, String) {
        let id = "gemini_0";
        let mut parent = harness
            .storage
            .load_session(parent_id)
            .await
            .unwrap()
            .unwrap();
        let calls = vec![ToolCall {
            id: id.into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: name.into(),
                arguments,
            },
        }];
        let assistant = Message::assistant("", Some(calls.clone()));
        let assistant_id = assistant.id.clone();
        let call = IdleChildDraftCall::new(&parent, &assistant_id, id, args).unwrap();
        parent.add_message(assistant);
        harness.storage.save_session(&parent).await.unwrap();
        let call_batch =
            AssistantToolCallBatch::capture(&parent, &calls, resolve_subagent).unwrap();
        let mut ctx = subagent_test_ctx(&parent.id, id);
        ctx.executing_caller = Some(Arc::new((&parent).into()));
        (
            Self {
                ctx,
                call_batch,
                assistant_id,
            },
            call.child_id().to_owned(),
        )
    }

    async fn from_disk(store: &SessionStoreV2, parent_id: &str, assistant_id: &str) -> Self {
        let mut parent = store.load_session(parent_id).await.unwrap().unwrap();
        let index = parent
            .messages
            .iter()
            .position(|message| message.id == assistant_id)
            .unwrap();
        parent.messages.truncate(index + 1);
        let calls = parent.messages[index].tool_calls.as_deref().unwrap();
        let call_batch = AssistantToolCallBatch::capture(&parent, calls, resolve_subagent).unwrap();
        let mut ctx = subagent_test_ctx(&parent.id, &calls[0].id);
        ctx.executing_caller = Some(Arc::new((&parent).into()));
        Self {
            ctx,
            call_batch,
            assistant_id: assistant_id.into(),
        }
    }

    fn with_forwarded_args(mut self, parent: &Session, args: &Value) -> Self {
        let assistant = parent
            .messages
            .iter()
            .find(|message| message.id == self.assistant_id)
            .unwrap();
        let mut call = assistant.tool_calls.as_ref().unwrap()[0].clone();
        call.function.arguments = args.to_string();
        self.call_batch = AssistantToolCallBatch::from_forwarded_checkpoint(
            parent,
            &bamboo_domain::SessionMessageId::parse(&assistant.id).unwrap(),
            call,
        );
        self
    }
}

fn resolve_subagent(reference: &str) -> Option<String> {
    bamboo_domain::resolve_tool_reference_name(reference, |name| name == "SubAgent")
}

impl DraftFixture {
    async fn new() -> Self {
        Self::setup(false, None).await
    }

    async fn nested() -> Self {
        Self::setup(true, None).await
    }

    async fn resident() -> Self {
        Self::setup(false, Some("review-worker")).await
    }

    async fn forwarded() -> Self {
        let mut fixture = Self::nested().await;
        let parent = fixture
            .harness
            .storage
            .load_session(fixture.ctx.ctx.session_id().unwrap())
            .await
            .unwrap()
            .unwrap();
        fixture.ctx = fixture.ctx.with_forwarded_args(&parent, &fixture.args);
        fixture
    }

    async fn setup(nested: bool, resident_name: Option<&str>) -> Self {
        let harness = build_test_harness_with_storage(None, None, true).await;
        let root_id = &harness.parent_session_id;
        let parent_id = if nested {
            let root = harness
                .storage
                .load_session(root_id)
                .await
                .unwrap()
                .unwrap();
            let parent =
                Session::new_child_of("draft-parent", &root, &root.model, "Delegate an idle draft");
            harness.storage.save_session(&parent).await.unwrap();
            parent.id
        } else {
            root_id.clone()
        };
        let mut args = json!({
            "action": "create",
            "title": "Review",
            "responsibility": "Inspect",
            "prompt": "Inspect the project",
            "workspace": harness.workspace_path,
            "auto_run": false,
            "wait": true
        });
        if let Some(name) = resident_name {
            args["lifecycle"] = json!("resident");
            args["name"] = json!(name);
        }
        let (ctx, child_id) = DraftInvocation::checkpoint_call(
            &harness,
            &parent_id,
            &args,
            "SubAgent",
            args.to_string(),
        )
        .await;
        let main = harness
            .adapter
            .session_store
            .sessions_root_dir()
            .join(root_id)
            .join("children")
            .join(&child_id)
            .join("session.json");
        Self {
            harness,
            ctx,
            args,
            child_id,
            main,
        }
    }

    fn register(tool: SubAgentTool) -> SharedTool {
        let registry = ToolRegistry::new();
        registry.register(tool).unwrap();
        registry.get("SubAgent").unwrap()
    }

    fn tool(&self) -> SharedTool {
        Self::register(self.harness.tool.clone())
    }

    // Publication can precede index creation and runtime overlay. Inspect
    // exactly the histories committed by this Main at the paused boundary.
    fn published_main(&self) -> Session {
        let bytes = bamboo_storage::v2::read_session_main_snapshot(&self.main).unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    async fn reopen(&self) -> (SharedTool, Arc<SessionStoreV2>) {
        let home = self.harness.adapter.session_store.bamboo_home_dir();
        let store = Arc::new(SessionStoreV2::new(home.to_path_buf()).await.unwrap());
        let mut adapter: ChildSessionAdapter = (*self.harness.adapter).clone();
        adapter.storage = store.clone();
        adapter.session_store = store.clone();
        adapter.persistence = Arc::new(bamboo_storage::LockedSessionStore::new(store.clone()));
        adapter.sessions_cache = Arc::default();
        let adapter = Arc::new(adapter);
        (
            Self::register(SubAgentTool::new(adapter.clone(), adapter)),
            store,
        )
    }

    async fn assert_absent(&self) {
        assert!(!self.main.parent().unwrap().exists());
        assert!(self
            .harness
            .storage
            .load_session(&self.child_id)
            .await
            .unwrap()
            .is_none());
        assert!(self
            .harness
            .adapter
            .session_store
            .get_index_entry(&self.child_id)
            .await
            .is_none());
        assert!(!self
            .harness
            .adapter
            .sessions_cache
            .contains_key(&self.child_id));
        self.assert_parent_did_not_wait().await;
    }

    async fn assert_parent_did_not_wait(&self) {
        let parent_id = self.ctx.ctx.session_id().unwrap();
        let parent = self
            .harness
            .storage
            .load_session(parent_id)
            .await
            .unwrap()
            .unwrap();
        assert!(parent
            .agent_runtime_state
            .as_ref()
            .and_then(|runtime| runtime.waiting_for_children.as_ref())
            .is_none());
        assert!(!self
            .harness
            .agent_runners
            .read()
            .await
            .contains_key(&self.child_id));
    }
}

async fn invoke(
    tool: SharedTool,
    args: Value,
    original: DraftInvocation,
) -> Result<Value, ToolError> {
    let result =
        AssistantToolCallBatch::scope(Some(original.call_batch), tool.invoke(args, original.ctx))
            .await?;
    let ToolOutcome::Completed(result) = result else {
        panic!("idle create should complete synchronously");
    };
    Ok(serde_json::from_str(&result.result).unwrap())
}

#[tokio::test]
async fn idle_child_draft_exact_retry_reuses_durable_child() {
    assert_idle_child_draft_exact_retry(DraftFixture::new().await).await;
}

#[tokio::test]
async fn nested_idle_child_draft_exact_retry_reuses_durable_child() {
    assert_idle_child_draft_exact_retry(DraftFixture::nested().await).await;
}

#[tokio::test]
async fn forwarded_idle_child_draft_exact_retry_reuses_durable_child() {
    assert_idle_child_draft_exact_retry(DraftFixture::forwarded().await).await;
}

#[tokio::test]
async fn forwarded_idle_child_draft_changed_arguments_conflict_with_durable_receipt() {
    let fixture = DraftFixture::forwarded().await;
    let first = invoke(fixture.tool(), fixture.args.clone(), fixture.ctx.clone())
        .await
        .unwrap();
    assert_eq!(first["child_session_id"], fixture.child_id);
    let before = tokio::fs::read(&fixture.main).await.unwrap();

    let (tool, store) = fixture.reopen().await;
    let parent = store
        .load_session(fixture.ctx.ctx.session_id().unwrap())
        .await
        .unwrap()
        .unwrap();
    let mut changed = fixture.args.clone();
    changed["prompt"] = json!("Replace the published draft");
    // The Host reconstructs the batch from this forwarded payload. The
    // published receipt must detect the mismatch on its own.
    let changed_call = fixture.ctx.with_forwarded_args(&parent, &changed);
    let error = invoke(tool, changed, changed_call).await.unwrap_err();
    assert!(
        matches!(error, ToolError::InvalidArguments(message) if message.contains("existing child or different input"))
    );
    assert_eq!(tokio::fs::read(&fixture.main).await.unwrap(), before);
}

#[tokio::test]
async fn resident_idle_child_draft_exact_retry_reuses_durable_child() {
    assert_idle_child_draft_exact_retry(DraftFixture::resident().await).await;
}

async fn assert_idle_child_draft_exact_retry(fixture: DraftFixture) {
    let (other_tool, other_store) = fixture.reopen().await;
    let (first, concurrent) = tokio::join!(
        invoke(fixture.tool(), fixture.args.clone(), fixture.ctx.clone()),
        invoke(other_tool, fixture.args.clone(), fixture.ctx.clone()),
    );
    for receipt in [first.unwrap(), concurrent.unwrap()] {
        assert_eq!(receipt["status"], "created");
        assert_eq!(receipt["child_session_id"], fixture.child_id);
    }
    let initial = other_store
        .load_session(&fixture.child_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        initial.parent_session_id.as_deref(),
        fixture.ctx.ctx.session_id()
    );
    assert_eq!(initial.root_session_id, fixture.harness.parent_session_id);
    let (tool, reopened) = fixture.reopen().await;
    let replay = DraftInvocation::from_disk(
        &reopened,
        fixture.ctx.ctx.session_id().unwrap(),
        &fixture.ctx.assistant_id,
    )
    .await;
    let receipt = invoke(tool.clone(), fixture.args.clone(), replay)
        .await
        .unwrap();
    assert_eq!(receipt["child_session_id"], fixture.child_id);
    let restored = reopened
        .load_session(&fixture.child_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(restored.created_at, initial.created_at);
    assert_eq!(restored.messages.len(), initial.messages.len());

    let different_lifecycle = if fixture.args["lifecycle"] == "resident" {
        "oneshot"
    } else {
        "resident"
    };
    for (field, replacement) in [
        ("prompt", json!("Replace this draft")),
        ("auto_run", json!(true)),
        ("lifecycle", json!(different_lifecycle)),
    ] {
        let mut changed = fixture.args.clone();
        changed[field] = replacement;
        let error = invoke(tool.clone(), changed, fixture.ctx.clone())
            .await
            .unwrap_err();
        assert!(
            matches!(error, ToolError::InvalidArguments(message) if message.contains("different input"))
        );
    }
    fixture.assert_parent_did_not_wait().await;
}

#[tokio::test]
async fn resident_idle_child_draft_replay_preserves_the_later_assignment() {
    let fixture = DraftFixture::resident().await;
    let root_id = &fixture.harness.parent_session_id;
    let first_args = fixture.args.clone();
    let first_call = fixture.ctx.clone();
    let tool = fixture.tool();
    let first = invoke(tool.clone(), first_args.clone(), first_call.clone())
        .await
        .unwrap();
    let child_id = first["child_session_id"].as_str().unwrap();

    let mut later_args = first_args.clone();
    later_args["prompt"] = json!("Inspect the latest revision");
    let (later_call, _) = DraftInvocation::checkpoint(&fixture.harness, &later_args).await;
    let later = invoke(tool, later_args, later_call).await.unwrap();
    assert_eq!(later["child_session_id"], child_id);
    assert_eq!(later["reused"], true);

    let (cold_tool, store) = fixture.reopen().await;
    let before = store.load_session(child_id).await.unwrap().unwrap();
    assert_eq!(
        before.metadata.get("assignment_prompt").map(String::as_str),
        Some("Inspect the latest revision")
    );
    let before_messages = serde_json::to_value(&before.messages).unwrap();
    let before_runtime = serde_json::to_value(&before.agent_runtime_state).unwrap();
    let replay = DraftInvocation::from_disk(&store, root_id, &first_call.assistant_id).await;
    let recovered = invoke(cold_tool, first_args, replay).await.unwrap();
    assert_eq!(recovered["child_session_id"], child_id);
    let after = store.load_session(child_id).await.unwrap().unwrap();
    assert_eq!(
        after.metadata.get("assignment_prompt"),
        before.metadata.get("assignment_prompt"),
        "replaying the original create must preserve the later assignment"
    );
    assert_eq!(
        serde_json::to_value(&after.messages).unwrap(),
        before_messages
    );
    assert_eq!(
        serde_json::to_value(&after.agent_runtime_state).unwrap(),
        before_runtime
    );
    assert_eq!(child_id, fixture.child_id);
}

#[tokio::test]
async fn resident_idle_reassignment_commits_workspace_and_task_together() {
    let fixture = DraftFixture::resident().await;
    let tool = fixture.tool();
    let first = invoke(tool.clone(), fixture.args.clone(), fixture.ctx.clone())
        .await
        .unwrap();
    assert_eq!(first["child_session_id"], fixture.child_id);

    let workspace = fixture.harness.workspace_path.join("next-assignment");
    tokio::fs::create_dir(&workspace).await.unwrap();
    let workspace = tokio::fs::canonicalize(workspace).await.unwrap();
    let mut next = fixture.args.clone();
    next["workspace"] = json!(workspace);
    next["prompt"] = json!("Inspect the next revision");
    let (call, _) = DraftInvocation::checkpoint(&fixture.harness, &next).await;

    let writer = &fixture.harness.adapter.session_store;
    let (_, reader) = fixture.reopen().await;
    let (reached, release) = writer.pause_full_save_at_main_for_test(&fixture.child_id, true);
    let caller = tokio::spawn(invoke(tool, next, call));
    tokio::time::timeout(Duration::from_secs(15), reached.wait())
        .await
        .unwrap();
    let published = fixture.published_main();
    let (durable, control) = tokio::time::timeout(Duration::from_secs(15), async {
        let durable = reader
            .load_session(&fixture.child_id)
            .await
            .unwrap()
            .unwrap();
        let control = reader
            .load_runtime_control_plane(&fixture.child_id)
            .await
            .unwrap()
            .unwrap();
        (durable, control)
    })
    .await
    .unwrap();
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    tokio::time::timeout(Duration::from_secs(15), release.wait())
        .await
        .unwrap();
    assert_eq!(published.workspace.as_deref(), workspace.to_str());
    assert_eq!(
        published
            .metadata
            .get("assignment_prompt")
            .map(String::as_str),
        Some("Inspect the next revision"),
        "the first durable write must contain both the workspace and its assignment",
    );
    assert_eq!(durable.workspace, published.workspace);
    assert_eq!(
        durable.metadata.get("assignment_prompt"),
        published.metadata.get("assignment_prompt")
    );
    assert_eq!(control.workspace, published.workspace);
    assert_eq!(
        control.child_launch_generation(),
        published.child_launch_generation()
    );
    fixture.assert_parent_did_not_wait().await;
}

#[tokio::test]
async fn resident_idle_reassignment_cancel_before_main_preserves_previous_task() {
    let fixture = DraftFixture::resident().await;
    let tool = fixture.tool();
    invoke(tool.clone(), fixture.args.clone(), fixture.ctx.clone())
        .await
        .unwrap();
    let (_, reader) = fixture.reopen().await;
    let before = reader
        .load_session(&fixture.child_id)
        .await
        .unwrap()
        .unwrap();
    let workspace = fixture.harness.workspace_path.join("cancelled-assignment");
    tokio::fs::create_dir(&workspace).await.unwrap();
    let mut next = fixture.args.clone();
    next["workspace"] = json!(workspace);
    next["prompt"] = json!("This assignment has not been published");
    let (call, _) = DraftInvocation::checkpoint(&fixture.harness, &next).await;

    let writer = &fixture.harness.adapter.session_store;
    let (reached, release) = writer.pause_full_save_at_main_for_test(&fixture.child_id, false);
    let caller = tokio::spawn(invoke(tool, next, call));
    tokio::time::timeout(Duration::from_secs(15), reached.wait())
        .await
        .unwrap();
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    tokio::time::timeout(Duration::from_secs(15), release.wait())
        .await
        .unwrap();
    // The assignment owner holds this lock through any durable projection.
    drop(
        fixture
            .harness
            .adapter
            .persistence
            .acquire_lock(&fixture.child_id)
            .await,
    );

    let after = reader
        .load_session(&fixture.child_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after.workspace, before.workspace);
    assert_eq!(
        after.metadata.get("assignment_prompt"),
        before.metadata.get("assignment_prompt")
    );
    assert_eq!(
        after.child_launch_generation(),
        before.child_launch_generation()
    );
    fixture.assert_parent_did_not_wait().await;
}

#[tokio::test]
async fn resident_idle_reassignment_recovers_on_either_side_of_main() {
    for after_main in [false, true] {
        let fixture = DraftFixture::resident().await;
        let tool = fixture.tool();
        invoke(tool.clone(), fixture.args.clone(), fixture.ctx.clone())
            .await
            .unwrap();
        let previous = fixture
            .harness
            .storage
            .load_session(&fixture.child_id)
            .await
            .unwrap()
            .unwrap();
        let mut next = fixture.args.clone();
        next["context"] = json!("accumulate");
        next["prompt"] = json!("Make a single durable assignment");
        let (call, _) = DraftInvocation::checkpoint(&fixture.harness, &next).await;
        fixture
            .harness
            .adapter
            .session_store
            .interrupt_full_save_at_main_for_test(&fixture.child_id, after_main);
        let error = invoke(tool, next.clone(), call.clone()).await.unwrap_err();
        assert!(
            matches!(error, ToolError::Execution(message) if message.contains("injected full save interruption"))
        );

        let (cold_tool, store) = fixture.reopen().await;
        let cold = store
            .load_session(&fixture.child_id)
            .await
            .unwrap()
            .unwrap();
        let control = store
            .load_runtime_control_plane(&fixture.child_id)
            .await
            .unwrap()
            .unwrap();
        let generation = previous.child_launch_generation() + u64::from(after_main);
        assert_eq!(
            cold.messages.len(),
            previous.messages.len() + usize::from(after_main)
        );
        assert_eq!(cold.child_launch_generation(), generation);
        assert_eq!(control.child_launch_generation(), generation);
        let result = invoke(cold_tool, next, call).await.unwrap();
        assert_eq!(result["child_session_id"], fixture.child_id);
        let recovered = store
            .load_session(&fixture.child_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(recovered.messages.len(), previous.messages.len() + 1);
        assert_eq!(
            recovered.child_launch_generation(),
            previous.child_launch_generation() + 1
        );
        fixture.assert_parent_did_not_wait().await;
    }
}

#[tokio::test]
async fn resident_idle_reassignment_cold_accumulate_retry_does_not_append_twice() {
    let fixture = DraftFixture::resident().await;
    let tool = fixture.tool();
    let first = invoke(tool.clone(), fixture.args.clone(), fixture.ctx.clone())
        .await
        .unwrap();
    assert_eq!(first["child_session_id"], fixture.child_id);

    let old_workspace = fixture.harness.workspace_path.join("previous-assignment");
    tokio::fs::create_dir(&old_workspace).await.unwrap();
    let mut next = fixture.args.clone();
    next["context"] = json!("accumulate");
    next["workspace"] = json!(old_workspace);
    next["prompt"] = json!("Preserve earlier messages and inspect the next revision");
    let (call, _) = DraftInvocation::checkpoint(&fixture.harness, &next).await;
    let assigned = invoke(tool, next.clone(), call.clone()).await.unwrap();
    assert_eq!(assigned["child_session_id"], fixture.child_id);
    assert_eq!(assigned["reused"], true);

    let (cold_tool, store) = fixture.reopen().await;
    let before = store
        .load_session(&fixture.child_id)
        .await
        .unwrap()
        .unwrap();
    let replay = DraftInvocation::from_disk(
        &store,
        &fixture.harness.parent_session_id,
        &call.assistant_id,
    )
    .await;
    let receipt = invoke(cold_tool.clone(), next.clone(), replay)
        .await
        .unwrap();
    assert_eq!(receipt["child_session_id"], fixture.child_id);
    let after = store
        .load_session(&fixture.child_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::to_value(&after.messages).unwrap(),
        serde_json::to_value(&before.messages).unwrap(),
        "retry must recover the earlier assignment without another appended message",
    );
    assert_eq!(
        after.child_launch_generation(),
        before.child_launch_generation()
    );

    let mut later = fixture.args.clone();
    later["prompt"] = json!("Reset to a later assignment");
    let (later_call, _) = DraftInvocation::checkpoint(&fixture.harness, &later).await;
    invoke(cold_tool.clone(), later, later_call).await.unwrap();
    tokio::fs::remove_dir(&old_workspace).await.unwrap();
    let latest = store
        .load_session(&fixture.child_id)
        .await
        .unwrap()
        .unwrap();
    let earlier = DraftInvocation::from_disk(
        &store,
        &fixture.harness.parent_session_id,
        &call.assistant_id,
    )
    .await;
    let receipt = invoke(cold_tool.clone(), next.clone(), earlier)
        .await
        .unwrap();
    assert_eq!(receipt["child_session_id"], fixture.child_id);
    let parent = store
        .load_session(&fixture.harness.parent_session_id)
        .await
        .unwrap()
        .unwrap();
    let mut changed = next;
    changed["prompt"] = json!("Change an already published occurrence");
    let conflict = call.with_forwarded_args(&parent, &changed);
    let error = invoke(cold_tool, changed, conflict).await.unwrap_err();
    assert!(
        matches!(error, ToolError::InvalidArguments(message) if message.contains("resident assignment conflicts with different input"))
    );
    let current = store
        .load_session(&fixture.child_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        current
            .metadata
            .get("assignment_prompt")
            .map(String::as_str),
        Some("Reset to a later assignment")
    );
    assert_eq!(
        current.child_launch_generation(),
        latest.child_launch_generation()
    );
    assert_eq!(
        serde_json::to_value(&current.messages).unwrap(),
        serde_json::to_value(&latest.messages).unwrap()
    );
    fixture.assert_parent_did_not_wait().await;
}

#[tokio::test]
async fn resident_idle_reassignment_retry_never_moves_to_a_replacement_resident() {
    use bamboo_engine::session_app::child_session::ChildSessionPort;

    let fixture = DraftFixture::resident().await;
    let tool = fixture.tool();
    invoke(tool.clone(), fixture.args.clone(), fixture.ctx.clone())
        .await
        .unwrap();
    let mut next = fixture.args.clone();
    next["prompt"] = json!("Only the original resident receives this work");
    let (call, _) = DraftInvocation::checkpoint(&fixture.harness, &next).await;
    invoke(tool.clone(), next.clone(), call.clone())
        .await
        .unwrap();

    assert!(fixture
        .harness
        .storage
        .delete_session(&fixture.child_id)
        .await
        .unwrap());
    let mut replacement_args = fixture.args.clone();
    replacement_args["prompt"] = json!("The replacement resident has its own work");
    let (replacement_call, replacement_id) =
        DraftInvocation::checkpoint(&fixture.harness, &replacement_args).await;
    let created = invoke(tool, replacement_args, replacement_call)
        .await
        .unwrap();
    assert_eq!(created["child_session_id"], replacement_id);
    assert_ne!(replacement_id, fixture.child_id);
    let root_id = &fixture.harness.parent_session_id;
    assert_eq!(
        fixture
            .harness
            .adapter
            .find_resident_child(root_id, "review-worker")
            .await
            .as_deref(),
        Some(replacement_id.as_str())
    );

    let (cold_tool, reader) = fixture.reopen().await;
    let before = reader.load_session(&replacement_id).await.unwrap().unwrap();
    let replay = DraftInvocation::from_disk(&reader, root_id, &call.assistant_id).await;
    let error = invoke(cold_tool, next, replay).await.unwrap_err();
    assert!(
        matches!(error, ToolError::Execution(message) if message.contains("idle resident assignment Child changed"))
    );
    let untouched = reader.load_session(&replacement_id).await.unwrap().unwrap();
    assert_eq!(
        untouched.child_launch_generation(),
        before.child_launch_generation()
    );
    assert_eq!(
        untouched.metadata.get("assignment_prompt"),
        before.metadata.get("assignment_prompt")
    );
    assert!(reader
        .load_session(&fixture.child_id)
        .await
        .unwrap()
        .is_none());
    fixture.assert_parent_did_not_wait().await;
}

#[tokio::test]
async fn resident_idle_reassignment_rejects_a_stale_same_generation_writer() {
    use bamboo_engine::session_app::child_session::apply_child_draft_message;

    let fixture = DraftFixture::resident().await;
    let tool = fixture.tool();
    invoke(tool.clone(), fixture.args.clone(), fixture.ctx.clone())
        .await
        .unwrap();
    let (_, writer) = fixture.reopen().await;
    let mut stale = writer
        .load_session(&fixture.child_id)
        .await
        .unwrap()
        .unwrap();
    apply_child_draft_message(&mut stale, "A concurrent uncommitted append").unwrap();

    let mut next = fixture.args.clone();
    next["context"] = json!("accumulate");
    next["prompt"] = json!("The published resident assignment");
    let (call, _) = DraftInvocation::checkpoint(&fixture.harness, &next).await;
    invoke(tool, next, call).await.unwrap();
    let published = writer
        .load_session(&fixture.child_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stale.child_launch_generation(),
        published.child_launch_generation()
    );
    assert_eq!(
        writer.save_session(&stale).await.unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    assert_eq!(
        writer.save_runtime_state(&stale).await.unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    let saved = writer
        .load_session(&fixture.child_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::to_value(&saved.messages).unwrap(),
        serde_json::to_value(&published.messages).unwrap()
    );
}

#[tokio::test]
async fn resident_idle_reassignment_reuses_a_child_after_its_native_actor_finishes() {
    use bamboo_domain::storage::{ChildActorRuntimeSave, ChildActorRuntimeWrite};
    use bamboo_domain::{
        ActorActivationClaim, ActorActivationFinish, ActorActivationStatus, ActorDirectoryPort,
    };

    let fixture = DraftFixture::resident().await;
    let tool = fixture.tool();
    invoke(tool.clone(), fixture.args.clone(), fixture.ctx.clone())
        .await
        .unwrap();
    let store = &fixture.harness.adapter.session_store;
    let initial = store
        .load_session(&fixture.child_id)
        .await
        .unwrap()
        .unwrap();
    let run_id = "resident-first-native-run";
    let now = chrono::Utc::now();
    let activation = store
        .claim_activation(&ActorActivationClaim {
            actor_id: initial.id.clone(),
            run_id: run_id.into(),
            lease_owner: "resident-test-host".into(),
            lease_expires_at: now + chrono::Duration::minutes(2),
            inbox_generation: 0,
            placement_ref: None,
            now,
        })
        .await
        .unwrap();
    let owner = ChildActorRuntimeWrite::from_session(activation.fence(), &initial).unwrap();
    store.start_activation(&owner.fence, now).await.unwrap();
    store.begin_host_run(&initial, run_id).await.unwrap();
    let mut finished = store
        .load_session(&fixture.child_id)
        .await
        .unwrap()
        .unwrap();
    finished.add_message(Message::assistant("Completed the first assignment", None));
    finished.set_last_run_status("completed");
    store
        .save_child_actor_runtime(ChildActorRuntimeSave {
            owner: &owner,
            session: &mut finished,
            runtime_only: false,
            inherited: None,
            finalized_wait: None,
            input: None,
            publish: Arc::new(|_| {}),
        })
        .await
        .unwrap();
    let terminal = store
        .finish_activation(
            &owner.fence,
            chrono::Utc::now(),
            ActorActivationFinish::Succeeded,
        )
        .await
        .unwrap();
    assert_eq!(terminal.status, ActorActivationStatus::Succeeded);

    let mut next = fixture.args.clone();
    next["prompt"] = json!("Inspect the next assignment after native completion");
    let (call, _) = DraftInvocation::checkpoint(&fixture.harness, &next).await;
    store.interrupt_full_save_at_main_for_test(&fixture.child_id, true);
    let error = invoke(tool.clone(), next, call).await.unwrap_err();
    assert!(
        matches!(error, ToolError::Execution(message) if message.contains("injected full save interruption"))
    );
    let draft = store
        .load_session(&fixture.child_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(draft.last_run_status().as_deref(), Some("pending"));
    assert_eq!(
        draft.child_launch_generation(),
        finished.child_launch_generation() + 1
    );
    assert_eq!(
        draft.metadata.get("assignment_prompt").map(String::as_str),
        Some("Inspect the next assignment after native completion")
    );
    let entry = store.inspect_actor(&fixture.child_id).await.unwrap();
    assert_eq!(entry.activation.as_ref(), Some(&terminal));
    let parent_id = &fixture.harness.parent_session_id;
    assert!(fixture
        .harness
        .adapter
        .terminal_child_ids(parent_id, std::slice::from_ref(&fixture.child_id))
        .await
        .is_empty());
    let (_, cold) = fixture.reopen().await;
    let pending = cold
        .load_runtime_control_plane(&fixture.child_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pending.last_run_status().as_deref(), Some("pending"));
    let result = tool
        .invoke(
            json!({"action":"cancel","child_session_id":fixture.child_id}),
            subagent_test_ctx(parent_id, "cancel-new-resident-draft"),
        )
        .await
        .unwrap();
    assert!(matches!(result, ToolOutcome::Completed(result) if result.success));
    let stopped = cold
        .load_runtime_control_plane(&fixture.child_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stopped.last_run_status().as_deref(), Some("cancelled"));
    assert_eq!(
        stopped.child_launch_generation(),
        draft.child_launch_generation()
    );
    fixture.assert_parent_did_not_wait().await;
}

#[tokio::test]
async fn idle_child_draft_repeated_provider_call_id_uses_each_assistant_message() {
    let fixture = DraftFixture::new().await;
    let tool = fixture.tool();
    let first = invoke(tool.clone(), fixture.args.clone(), fixture.ctx.clone())
        .await
        .unwrap();
    let mut repaired_arguments = fixture.args.to_string();
    assert_eq!(repaired_arguments.pop(), Some('}'));
    let (second_ctx, second_id) = DraftInvocation::checkpoint_call(
        &fixture.harness,
        &fixture.harness.parent_session_id,
        &fixture.args,
        "SubSession",
        repaired_arguments,
    )
    .await;
    let second = invoke(tool, fixture.args.clone(), second_ctx)
        .await
        .unwrap();
    assert_eq!(first["child_session_id"], fixture.child_id);
    assert_eq!(second["child_session_id"], second_id);
    assert_ne!(first["child_session_id"], second["child_session_id"]);
    let mut resident = fixture.args.clone();
    resident["lifecycle"] = json!("resident");
    resident["name"] = json!("review-worker");
    let (resident_ctx, _) = DraftInvocation::checkpoint(&fixture.harness, &resident).await;
    let resident = invoke(fixture.tool(), resident, resident_ctx)
        .await
        .unwrap();
    assert_eq!(resident["status"], "created");
    assert_eq!(resident["lifecycle"], "resident");
    let (reopened_tool, reopened) = fixture.reopen().await;
    let replay_ctx = DraftInvocation::from_disk(
        &reopened,
        &fixture.harness.parent_session_id,
        &fixture.ctx.assistant_id,
    )
    .await;
    let replay = invoke(reopened_tool, fixture.args.clone(), replay_ctx)
        .await
        .unwrap();
    assert_eq!(replay["child_session_id"], first["child_session_id"]);
}

#[tokio::test]
async fn idle_child_draft_cancel_before_publication_discards_stage() {
    assert_idle_child_draft_cancel_before_publication(DraftFixture::new().await).await;
}

#[tokio::test]
async fn nested_idle_child_draft_cancel_before_publication_discards_stage() {
    assert_idle_child_draft_cancel_before_publication(DraftFixture::nested().await).await;
}

#[tokio::test]
async fn forwarded_idle_child_draft_cancel_before_publication_discards_stage() {
    assert_idle_child_draft_cancel_before_publication(DraftFixture::forwarded().await).await;
}

#[tokio::test]
async fn resident_idle_child_draft_cancel_before_publication_discards_stage() {
    assert_idle_child_draft_cancel_before_publication(DraftFixture::resident().await).await;
}

async fn assert_idle_child_draft_cancel_before_publication(fixture: DraftFixture) {
    let store = &fixture.harness.adapter.session_store;
    let (reached, release) = store.pause_full_save_at_main_for_test(&fixture.child_id, false);
    let caller = tokio::spawn(invoke(
        fixture.tool(),
        fixture.args.clone(),
        fixture.ctx.clone(),
    ));
    tokio::time::timeout(Duration::from_secs(15), reached.wait())
        .await
        .unwrap();
    fixture.assert_absent().await;
    for (field, replacement) in [("auto_run", json!(true)), ("prompt", json!("Changed work"))] {
        let mut changed = fixture.args.clone();
        changed[field] = replacement;
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            invoke(fixture.tool(), changed, fixture.ctx.clone()),
        )
        .await
        .expect("changed input fails before waiting for staging")
        .unwrap_err();
        assert!(
            matches!(error, ToolError::InvalidArguments(message) if message.contains("different input"))
        );
    }
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    release.wait().await;
    // The detached publisher keeps this lock through staging cleanup.
    drop(
        fixture
            .harness
            .adapter
            .persistence
            .acquire_lock(&fixture.child_id)
            .await,
    );
    fixture.assert_absent().await;
    let mut files = tokio::fs::read_dir(store.bamboo_home_dir()).await.unwrap();
    while let Some(entry) = files.next_entry().await.unwrap() {
        assert!(!entry
            .file_name()
            .to_string_lossy()
            .starts_with(".idle-child-draft-"));
    }
    let (tool, _) = fixture.reopen().await;
    let receipt = invoke(tool, fixture.args.clone(), fixture.ctx.clone())
        .await
        .unwrap();
    assert_eq!(receipt["child_session_id"], fixture.child_id);
    fixture.assert_parent_did_not_wait().await;
}

#[tokio::test]
async fn idle_child_draft_cancel_after_publication_retains_birth() {
    assert_idle_child_draft_cancel_after_publication(DraftFixture::new().await).await;
}

#[tokio::test]
async fn nested_idle_child_draft_cancel_after_publication_retains_birth() {
    assert_idle_child_draft_cancel_after_publication(DraftFixture::nested().await).await;
}

#[tokio::test]
async fn forwarded_idle_child_draft_cancel_after_publication_retains_birth() {
    assert_idle_child_draft_cancel_after_publication(DraftFixture::forwarded().await).await;
}

#[tokio::test]
async fn resident_idle_child_draft_cancel_after_publication_retains_birth() {
    assert_idle_child_draft_cancel_after_publication(DraftFixture::resident().await).await;
}

async fn assert_idle_child_draft_cancel_after_publication(fixture: DraftFixture) {
    let store = &fixture.harness.adapter.session_store;
    let (reached, release) = store.pause_full_save_at_main_for_test(&fixture.child_id, true);
    let caller = tokio::spawn(invoke(
        fixture.tool(),
        fixture.args.clone(),
        fixture.ctx.clone(),
    ));
    tokio::time::timeout(Duration::from_secs(15), reached.wait())
        .await
        .unwrap();
    let initial = fixture.published_main();
    assert_eq!(initial.id, fixture.child_id);
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    release.wait().await;
    drop(
        fixture
            .harness
            .adapter
            .persistence
            .acquire_lock(&fixture.child_id)
            .await,
    );

    let (tool, reopened) = fixture.reopen().await;
    let receipt = invoke(tool, fixture.args.clone(), fixture.ctx.clone())
        .await
        .unwrap();
    assert_eq!(receipt["child_session_id"], initial.id);
    assert_eq!(
        reopened
            .load_session(&initial.id)
            .await
            .unwrap()
            .unwrap()
            .created_at,
        initial.created_at
    );
    fixture.assert_parent_did_not_wait().await;
}

#[tokio::test]
async fn idle_child_draft_write_interruption_retries_through_cold_store() {
    assert_idle_child_draft_write_interruption(DraftFixture::new().await).await;
}

#[tokio::test]
async fn nested_idle_child_draft_write_interruption_retries_through_cold_store() {
    assert_idle_child_draft_write_interruption(DraftFixture::nested().await).await;
}

#[tokio::test]
async fn resident_idle_child_draft_write_interruption_retries_through_cold_store() {
    assert_idle_child_draft_write_interruption(DraftFixture::resident().await).await;
}

#[tokio::test]
async fn resident_idle_child_draft_keeps_one_named_child_before_indexing() {
    let fixture = DraftFixture::resident().await;
    let root_id = &fixture.harness.parent_session_id;
    let mut later_args = fixture.args.clone();
    later_args["prompt"] = json!("Work after the first resident is ready");
    let (later_call, later_id) = DraftInvocation::checkpoint(&fixture.harness, &later_args).await;
    let (peer_tool, peer_store) = fixture.reopen().await;
    let store = &fixture.harness.adapter.session_store;
    store.interrupt_full_save_at_main_for_test(&fixture.child_id, true);
    let interruption = invoke(fixture.tool(), fixture.args.clone(), fixture.ctx.clone())
        .await
        .unwrap_err();
    assert!(interruption.to_string().contains("was published"));
    assert!(fixture.main.is_file());
    assert!(store.get_index_entry(&fixture.child_id).await.is_none());
    assert!(peer_store
        .get_index_entry(&fixture.child_id)
        .await
        .is_none());

    let conflict = invoke(peer_tool.clone(), later_args.clone(), later_call.clone())
        .await
        .unwrap_err();
    assert!(
        conflict
            .to_string()
            .contains("resident Child 'review-worker' already exists"),
        "{conflict}"
    );
    let later_dir = fixture
        .main
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join(&later_id);
    assert!(!later_dir.exists());
    assert!(peer_store.load_session(&later_id).await.unwrap().is_none());

    // The ordinary first-birth writer shares the same name constraint.
    let root = peer_store.load_session(root_id).await.unwrap().unwrap();
    let mut other = Session::new_child_of("other-resident", &root, &root.model, "Another resident");
    other.metadata.insert("lifecycle".into(), "resident".into());
    other
        .metadata
        .insert("resident_name".into(), "review-worker".into());
    let conflict = peer_store.save_session(&other).await.unwrap_err();
    assert_eq!(conflict.kind(), std::io::ErrorKind::AlreadyExists);
    assert!(peer_store.load_session(&other.id).await.unwrap().is_none());

    let recovered = invoke(peer_tool.clone(), fixture.args.clone(), fixture.ctx.clone())
        .await
        .unwrap();
    assert_eq!(recovered["child_session_id"], fixture.child_id);
    let later = invoke(peer_tool, later_args, later_call).await.unwrap();
    assert_eq!(later["child_session_id"], fixture.child_id);
    assert_eq!(later["reused"], true);
    assert!(!later_dir.exists());
    fixture.assert_parent_did_not_wait().await;
}

async fn assert_idle_child_draft_write_interruption(fixture: DraftFixture) {
    let store = &fixture.harness.adapter.session_store;
    store.interrupt_full_save_at_main_for_test(&fixture.child_id, false);
    let error = invoke(fixture.tool(), fixture.args.clone(), fixture.ctx.clone())
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("injected full save interruption at Main"),
        "{error}"
    );
    fixture.assert_absent().await;

    store.interrupt_full_save_at_main_for_test(&fixture.child_id, true);
    let error = invoke(fixture.tool(), fixture.args.clone(), fixture.ctx.clone())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("was published"));
    assert!(error.to_string().contains(&fixture.child_id));
    assert!(store.get_index_entry(&fixture.child_id).await.is_none());
    let initial = fixture.published_main();

    let (tool, reopened) = fixture.reopen().await;
    let receipt = invoke(tool, fixture.args.clone(), fixture.ctx.clone())
        .await
        .unwrap();
    assert_eq!(receipt["child_session_id"], fixture.child_id);
    let restored = reopened
        .load_session(&fixture.child_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(restored.created_at, initial.created_at);
    assert!(reopened.get_index_entry(&fixture.child_id).await.is_some());
    fixture.assert_parent_did_not_wait().await;
}
