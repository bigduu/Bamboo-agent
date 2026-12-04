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
    let initial: Session =
        serde_json::from_slice(&tokio::fs::read(&fixture.main).await.unwrap()).unwrap();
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
    let initial: Session =
        serde_json::from_slice(&tokio::fs::read(&fixture.main).await.unwrap()).unwrap();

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
