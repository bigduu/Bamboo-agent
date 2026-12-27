use super::*;

use std::collections::HashMap;
use std::sync::Arc;

use bamboo_agent_core::storage::Storage;
use bamboo_agent_core::tools::{ToolCtx, ToolExecutionContext};
use bamboo_agent_core::Session;
use bamboo_domain::{TaskItem, TaskList};
use bamboo_storage::LockedSessionStore;
use serde_json::Value;
use tokio::sync::Mutex as AsyncMutex;
use tokio::sync::RwLock;

#[derive(Default)]
struct TestStorage {
    sessions: RwLock<HashMap<String, Session>>,
}

#[async_trait]
impl Storage for TestStorage {
    async fn save_session(&self, session: &Session) -> std::io::Result<()> {
        self.sessions
            .write()
            .await
            .insert(session.id.clone(), session.clone());
        Ok(())
    }

    async fn load_session(&self, session_id: &str) -> std::io::Result<Option<Session>> {
        Ok(self.sessions.read().await.get(session_id).cloned())
    }

    async fn delete_session(&self, session_id: &str) -> std::io::Result<bool> {
        Ok(self.sessions.write().await.remove(session_id).is_some())
    }
}

fn test_context(session_id: &str) -> ToolCtx {
    ToolExecutionContext {
        executing_supervisor: None,
        session_id: Some(session_id),
        root_session_id: None,
        tool_call_id: "tool-call-1",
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

fn build_tool(data_dir: &std::path::Path) -> (LedgerTool, Arc<dyn Storage>) {
    build_tool_with_optional_session(data_dir, None, None)
}

fn build_tool_for_session(
    data_dir: &std::path::Path,
    session: Session,
    project_store: Option<Arc<bamboo_projects::ProjectStore>>,
) -> (LedgerTool, Arc<dyn Storage>) {
    build_tool_with_optional_session(data_dir, Some(session), project_store)
}

fn build_tool_with_optional_session(
    data_dir: &std::path::Path,
    session: Option<Session>,
    project_store: Option<Arc<bamboo_projects::ProjectStore>>,
) -> (LedgerTool, Arc<dyn Storage>) {
    let sessions: bamboo_engine::SessionCache = Arc::default();
    if let Some(session) = session {
        sessions.insert(
            session.id.clone(),
            Arc::new(bamboo_engine::SessionSnapshot::new(session)),
        );
    }
    let storage: Arc<dyn Storage> = Arc::new(TestStorage::default());
    let persistence = Arc::new(LockedSessionStore::new(storage.clone()));
    let session_repo =
        bamboo_engine::SessionRepository::new(sessions, storage.clone(), persistence);
    let tool = LedgerTool::new(session_repo, data_dir);
    (
        match project_store {
            Some(project_store) => tool.with_project_store(project_store),
            None => tool,
        },
        storage,
    )
}

async fn invoke(tool: &LedgerTool, session_id: &str, args: Value) -> Value {
    let outcome = tool.invoke(args, test_context(session_id)).await.unwrap();
    let ToolOutcome::Completed(result) = outcome else {
        panic!("expected Completed outcome");
    };
    assert!(result.success);
    serde_json::from_str(&result.result).unwrap()
}

async fn personal_tool(home: &std::path::Path) -> (PersonalLedgerTool, ToolCtx) {
    let storage = Arc::new(
        bamboo_storage::SessionStoreV2::new(home.join("sessions"))
            .await
            .unwrap(),
    );
    let bootstrap =
        bamboo_engine::session_app::supervisor::SupervisorSessionService::new(storage.clone())
            .get_or_create_default("model")
            .await
            .unwrap();
    let session = storage
        .load_session(&bootstrap.session_id)
        .await
        .unwrap()
        .unwrap();
    let repo = bamboo_engine::SessionRepository::new(
        Default::default(),
        storage.clone(),
        Arc::new(LockedSessionStore::new(storage)),
    );
    let mut ctx = test_context(&session.id);
    ctx.executing_caller = Some(Arc::new(bamboo_domain::SessionCallerReference::from(
        &session,
    )));
    ctx.executing_supervisor =
        bamboo_agent_core::tools::ExecutingSupervisorObservation::capture_from_executing_session(
            &session,
        );
    (
        PersonalLedgerTool(Arc::new(LedgerTool::new(repo, home))),
        ctx,
    )
}

async fn personal_call(tool: &PersonalLedgerTool, ctx: &ToolCtx, args: Value) -> Value {
    let result = tool
        .invoke(args, ctx.clone())
        .await
        .unwrap()
        .into_tool_result();
    assert!(result.success, "{}", result.result);
    serde_json::from_str(&result.result).unwrap()
}

#[tokio::test]
async fn personal_ledger_rejects_untrusted_and_stale_callers_and_invalid_inputs() {
    let dir = tempfile::tempdir().unwrap();
    let (tool, ctx) = personal_tool(dir.path()).await;
    let query = json!({"action":"agenda"});
    let mut stale = ctx.clone();
    Arc::make_mut(stale.executing_caller.as_mut().unwrap()).root_tool_authority_revision += 1;
    let mut missing = ctx.clone();
    missing.executing_caller = None;
    for unauthorized in [
        stale,
        missing,
        test_context("root"),
        test_context(bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID),
    ] {
        assert!(tool.invoke(query.clone(), unauthorized).await.is_err());
    }
    for invalid in [
        json!({"action":"agenda","project_key":"other"}),
        json!({"action":"create","title":"Plan","scope":"project"}),
        json!({"action":"create","title":"Plan","remind_at":"2020-01-01T01:00:00Z"}),
        json!({"action":"create","title":"Plan","due_at":"2027-01-01"}),
        json!({"action":"create","title":"Plan","recurrence":{"kind":"daily"}}),
        json!({"action":"complete","id":"item"}),
    ] {
        let result = bamboo_tools::permission::with_permission_replay_generation(
            ctx.session_id().unwrap(),
            &ctx.tool_call_id,
            Some("invalid-request"),
            tool.invoke(invalid.clone(), ctx.clone()),
        )
        .await;
        assert!(
            matches!(result, Err(ToolError::InvalidArguments(_))),
            "{invalid}"
        );
    }
    let mut plan = ctx.clone();
    plan.plan_read_only = true;
    let error = tool
        .invoke(json!({"action":"create","title":"Forbidden"}), plan.clone())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("Plan mode"));
    assert_eq!(personal_call(&tool, &plan, query).await["total"], 0);
}

#[tokio::test]
async fn personal_ledger_retries_are_bound_to_the_original_assistant_message() {
    use bamboo_agent_core::tools::{context::AssistantToolCallBatch, FunctionCall, ToolCall};
    let dir = tempfile::tempdir().unwrap();
    let (tool, ctx) = personal_tool(dir.path()).await;
    let session = tool
        .0
        .session_repo
        .storage()
        .load_session(ctx.session_id().unwrap())
        .await
        .unwrap()
        .unwrap();
    let args = json!({"action":"create","title":"Book the next visit"});
    let create = |message_id: &str| {
        let batch = AssistantToolCallBatch::from_forwarded_checkpoint(
            &session,
            &bamboo_domain::SessionMessageId::parse(message_id).unwrap(),
            ToolCall {
                id: ctx.tool_call_id.to_string(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "personal_ledger".into(),
                    arguments: args.to_string(),
                },
            },
        );
        AssistantToolCallBatch::scope(Some(batch), tool.invoke(args.clone(), ctx.clone()))
    };
    assert!(tool.invoke(args.clone(), ctx.clone()).await.is_err());
    create("message-one").await.unwrap();
    assert!(create("message-one").await.is_err());
    assert_eq!(
        personal_call(&tool, &ctx, json!({"action":"agenda"})).await["total"],
        1
    );
    create("message-two").await.unwrap();
    assert_eq!(
        personal_call(&tool, &ctx, json!({"action":"agenda"})).await["total"],
        2
    );
}

#[tokio::test]
async fn personal_ledger_scopes_reads_preserves_deadlines_and_guards_edits() {
    let dir = tempfile::tempdir().unwrap();
    let (tool, ctx) = personal_tool(dir.path()).await;
    let mut other = LedgerRecord::new("project_only", RecordKind::Todo, "Private project");
    other.scope = LedgerScope::Project;
    other.project_key = Some("other".into());
    tool.0.store.write_record(other, None).await.unwrap();
    let mut suggestion = LedgerRecord::new("candidate", RecordKind::Todo, "Unconfirmed");
    suggestion.source.created_by = RecordActor::Extractor;
    suggestion.tags.push("suggested".into());
    tool.0.store.write_record(suggestion, None).await.unwrap();
    let event = LedgerRecord::new("meeting", RecordKind::Event, "Meeting");
    let event = tool
        .0
        .store
        .write_record(event, Some("hidden body".into()))
        .await
        .unwrap();
    assert!(tool
        .invoke(
            json!({"action":"cancel","id":"meeting","expected_updated_at":event.record.updated_at}),
            ctx.clone()
        )
        .await
        .is_err());
    let next = Utc::now() + chrono::Duration::hours(4);
    let due = next + chrono::Duration::hours(2);
    let create = json!({
        "action":"create","title":"Collect tickets","waiting_for":"Lina","remind_at":next,"due_at":due
    });
    let replay = || {
        bamboo_tools::permission::with_permission_replay_generation(
            ctx.session_id().unwrap(),
            &ctx.tool_call_id,
            Some("request-1"),
            tool.invoke(create.clone(), ctx.clone()),
        )
    };
    let saved: Value =
        serde_json::from_str(&replay().await.unwrap().into_tool_result().result).unwrap();
    assert!(replay().await.is_err());
    assert_eq!(saved["saved"], true);
    assert_eq!(saved["reminder_scheduled"], false);
    assert!(!saved["warnings"].as_array().unwrap().is_empty());
    let list = personal_call(&tool, &ctx, json!({"action":"agenda"})).await;
    assert_eq!(list["total"], 2);
    assert!(!list.to_string().contains("hidden body"));
    let waiting = personal_call(&tool, &ctx, json!({"action":"agenda","waiting_only":true})).await;
    assert_eq!(waiting["total"], 1);
    let item = &waiting["items"][0];
    assert_eq!(item["waiting_for"], "Lina");
    let change = json!({"action":"reschedule","id":item["id"],"expected_updated_at":item["updated_at"],
        "remind_at":next + chrono::Duration::hours(1)});
    let moved = personal_call(&tool, &ctx, change.clone()).await;
    assert_eq!(moved["item"]["due_at"], json!(due));
    assert!(tool.invoke(change, ctx.clone()).await.is_err());
    let cancelled = personal_call(
        &tool,
        &ctx,
        json!({"action":"cancel","id":item["id"],
        "expected_updated_at":moved["item"]["updated_at"]}),
    )
    .await;
    assert_eq!(cancelled["item"]["status"], "cancelled");
    assert_eq!(
        personal_call(&tool, &ctx, json!({"action":"agenda","waiting_only":true})).await["total"],
        0
    );
}

#[tokio::test]
async fn assigned_project_ledger_scope_is_stable_across_workspace_switches() {
    let dir = tempfile::tempdir().unwrap();
    let workspace_one = dir.path().join("workspace-one");
    let workspace_two = dir.path().join("workspace-two");
    std::fs::create_dir_all(&workspace_one).unwrap();
    std::fs::create_dir_all(&workspace_two).unwrap();
    let project_store = Arc::new(bamboo_projects::ProjectStore::open(dir.path()).unwrap());
    let project = project_store
        .create_with_bindings(
            "Ledger Project",
            None,
            vec![
                bamboo_domain::WorkspaceBinding {
                    path: workspace_one.to_string_lossy().into_owned(),
                    label: None,
                    git_common_dir: None,
                },
                bamboo_domain::WorkspaceBinding {
                    path: workspace_two.to_string_lossy().into_owned(),
                    label: None,
                    git_common_dir: None,
                },
            ],
        )
        .unwrap();
    let mut session = Session::new("session-1", "test-model");
    session.set_project_id_meta(format!("  {}  ", project.id));
    session.set_workspace_path_meta(workspace_one.to_string_lossy().into_owned());
    let (tool, _) =
        build_tool_for_session(dir.path(), session.clone(), Some(project_store.clone()));

    let first = invoke(
        &tool,
        "session-1",
        serde_json::json!({
            "action": "upsert",
            "scope": "project",
            "project_key": project.id.as_str(),
            "title": "First Project record"
        }),
    )
    .await;
    assert_eq!(first["data"]["record"]["project_key"], project.id.as_str());

    session.set_workspace_path_meta(workspace_two.to_string_lossy().into_owned());
    tool.session_repo.save_and_cache(&mut session).await;
    let second = invoke(
        &tool,
        "session-1",
        serde_json::json!({
            "action": "upsert",
            "scope": "project",
            "title": "Second Project record"
        }),
    )
    .await;
    assert_eq!(second["data"]["record"]["project_key"], project.id.as_str());
    let queried = invoke(
        &tool,
        "session-1",
        serde_json::json!({"action": "query", "scope": "project"}),
    )
    .await;
    assert_eq!(queried["matched"], 2);
    // A project and the global store can have the same externally supplied id.
    let id = first["data"]["record"]["id"].as_str().unwrap();
    invoke(
        &tool,
        "session-1",
        serde_json::json!({
            "action":"upsert", "scope":"global", "id":id, "title":"Global"
        }),
    )
    .await;
    let transitioned = invoke(
        &tool,
        "session-1",
        serde_json::json!({
            "action":"transition", "scope":"project", "id":id, "status":"done"
        }),
    )
    .await;
    assert_eq!(
        transitioned["data"]["record"]["project_key"],
        project.id.as_str()
    );
    let global = invoke(
        &tool,
        "session-1",
        serde_json::json!({"action":"get", "scope":"global", "id":id}),
    )
    .await;
    assert_eq!(global["data"]["record"]["status"], "open");
    assert!(dir
        .path()
        .join("ledger/v1/scopes/projects")
        .join(project.id.as_str())
        .join("records")
        .is_dir());
}

#[tokio::test]
async fn ledger_rejects_cross_project_key_and_unassigned_project_writes() {
    let dir = tempfile::tempdir().unwrap();
    let project_store = Arc::new(bamboo_projects::ProjectStore::open(dir.path()).unwrap());
    let project = project_store
        .create("Assigned Project", None)
        .expect("create Project");
    let mut assigned = Session::new("session-1", "test-model");
    assigned.set_project_id_meta(project.id.to_string());
    let (assigned_tool, _) =
        build_tool_for_session(dir.path(), assigned, Some(project_store.clone()));
    let mismatch = assigned_tool
        .invoke(
            serde_json::json!({
                "action": "upsert",
                "scope": "project",
                "project_key": "other-project",
                "title": "Must not write"
            }),
            test_context("session-1"),
        )
        .await
        .expect_err("cross-Project key must fail");
    assert!(mismatch
        .to_string()
        .contains("does not match assigned Project"));

    let workspace = dir.path().join("workspace");
    std::fs::create_dir_all(&workspace).unwrap();
    let mut unassigned = Session::new("session-1", "test-model");
    unassigned.set_workspace_path_meta(workspace.to_string_lossy().into_owned());
    let (unassigned_tool, _) = build_tool_for_session(dir.path(), unassigned, None);
    let denied = unassigned_tool
        .invoke(
            serde_json::json!({
                "action": "upsert",
                "scope": "project",
                "title": "Must remain read-only"
            }),
            test_context("session-1"),
        )
        .await
        .expect_err("unassigned Project write must fail");
    assert!(denied
        .to_string()
        .contains("project scope requires an assigned Project"));

    let mut invalid = Session::new("invalid-session", "test-model");
    invalid.set_project_id_meta("../malformed");
    let (invalid_tool, _) = build_tool_for_session(dir.path(), invalid, Some(project_store));
    let invalid_identity = invalid_tool
        .invoke(
            serde_json::json!({"action": "query", "scope": "all"}),
            test_context("invalid-session"),
        )
        .await
        .expect_err("invalid persisted Project identity must fail closed");
    assert!(invalid_identity
        .to_string()
        .contains("invalid Project identity"));
}

#[tokio::test]
async fn upsert_get_transition_lifecycle() {
    let dir = tempfile::tempdir().unwrap();
    let (tool, _storage) = build_tool(dir.path());

    let created = invoke(
        &tool,
        "session-1",
        serde_json::json!({
            "action": "upsert",
            "title": "Renew passport",
            "kind": "todo",
            "due_at": "2026-08-01",
            "priority": "high",
            "tags": ["Errands"],
            "excerpt": "I must renew my passport before August"
        }),
    )
    .await;
    assert_eq!(created["result"], "create");
    let id = created["data"]["record"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(created["data"]["record"]["scope"], "global");
    assert_eq!(created["data"]["record"]["tags"][0], "errands");

    // Update by id: only provided fields change.
    let updated = invoke(
        &tool,
        "session-1",
        serde_json::json!({
            "action": "upsert",
            "id": id,
            "body": "Bring the old passport and two photos."
        }),
    )
    .await;
    assert_eq!(updated["result"], "update");
    assert_eq!(updated["data"]["record"]["title"], "Renew passport");
    assert_eq!(
        updated["data"]["body"],
        "Bring the old passport and two photos."
    );

    let done = invoke(
        &tool,
        "session-1",
        serde_json::json!({
            "action": "transition",
            "id": id,
            "status": "done",
            "reason": "picked it up"
        }),
    )
    .await;
    assert_eq!(done["data"]["record"]["status"], "done");

    let fetched = invoke(
        &tool,
        "session-1",
        serde_json::json!({"action": "get", "id": id}),
    )
    .await;
    assert_eq!(fetched["data"]["record"]["status"], "done");
}

#[tokio::test]
async fn query_filters_by_status_and_time_window() {
    let dir = tempfile::tempdir().unwrap();
    let (tool, _storage) = build_tool(dir.path());

    for (title, due) in [
        ("Early", "2026-07-14T09:00:00Z"),
        ("Late", "2026-09-01T09:00:00Z"),
    ] {
        invoke(
            &tool,
            "session-1",
            serde_json::json!({"action": "upsert", "title": title, "due_at": due}),
        )
        .await;
    }

    let windowed = invoke(
        &tool,
        "session-1",
        serde_json::json!({
            "action": "query",
            "due_before": "2026-08-01T00:00:00Z"
        }),
    )
    .await;
    assert_eq!(windowed["returned"], 1);
    assert_eq!(windowed["records"][0]["title"], "Early");

    let open = invoke(&tool, "session-1", serde_json::json!({"action": "query"})).await;
    assert_eq!(open["returned"], 2);
}

#[tokio::test]
async fn agenda_returns_buckets() {
    use bamboo_domain::DiscoverCapabilitiesRequest;
    use bamboo_skills::capability_discovery::{
        project_tool_capability_metadata, CapabilityDiscoveryIndex,
    };
    use bamboo_skills::WorkflowCatalogSnapshot;

    let dir = tempfile::tempdir().unwrap();
    let (tool, _storage) = build_tool(dir.path());

    let empty_catalog = WorkflowCatalogSnapshot::default();
    let index = CapabilityDiscoveryIndex::from_snapshots(
        project_tool_capability_metadata(&[tool.to_schema()]),
        &empty_catalog,
        &empty_catalog,
        &Default::default(),
    );
    let found = index
        .discover(&DiscoverCapabilitiesRequest {
            query: "upcoming agenda".into(),
            kinds: None,
            limit: Some(1),
        })
        .unwrap();
    assert_eq!(found.matches[0].capability_ref, "tool:ledger");
    assert!(found.matches[0].summary.contains("agenda action"));

    invoke(
        &tool,
        "session-1",
        serde_json::json!({
            "action": "upsert",
            "title": "Yesterday's thing",
            "due_at": "2020-01-01T09:00:00Z"
        }),
    )
    .await;

    let args = serde_json::json!({"action": "agenda"});
    assert_eq!(tool.classify(&args), ToolClass::READONLY_PARALLEL);
    let agenda = invoke(&tool, "session-1", args).await;
    assert_eq!(agenda["agenda"]["overdue"][0]["title"], "Yesterday's thing");
}

#[tokio::test]
async fn decompose_creates_children_under_parent_scope() {
    let dir = tempfile::tempdir().unwrap();
    let (tool, _storage) = build_tool(dir.path());

    let parent = invoke(
        &tool,
        "session-1",
        serde_json::json!({"action": "upsert", "title": "Plan the trip", "kind": "todo"}),
    )
    .await;
    let parent_id = parent["data"]["record"]["id"].as_str().unwrap().to_string();

    let decomposed = invoke(
        &tool,
        "session-1",
        serde_json::json!({
            "action": "decompose",
            "parent_id": parent_id,
            "children": [
                {"title": "Book flights", "due_at": "2026-07-20", "priority": "high"},
                {"title": "Reserve hotel"}
            ]
        }),
    )
    .await;
    assert_eq!(decomposed["created"].as_array().unwrap().len(), 2);
    assert_eq!(
        decomposed["created"][0]["relations"]["parent_id"],
        parent_id
    );

    let fetched = invoke(
        &tool,
        "session-1",
        serde_json::json!({"action": "get", "id": parent_id}),
    )
    .await;
    assert_eq!(fetched["children"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn promote_lifts_incomplete_task_items_and_remaps_relations() {
    let dir = tempfile::tempdir().unwrap();
    let (tool, storage) = build_tool(dir.path());

    let mut session = Session::new("session-1", "test-model");
    session.task_list = Some(TaskList {
        session_id: "session-1".to_string(),
        title: "work".to_string(),
        items: vec![
            TaskItem {
                id: "t1".to_string(),
                description: "Design the schema".to_string(),
                status: TaskItemStatus::Completed,
                ..TaskItem::default()
            },
            TaskItem {
                id: "t2".to_string(),
                description: "Implement the store".to_string(),
                status: TaskItemStatus::InProgress,
                ..TaskItem::default()
            },
            TaskItem {
                id: "t3".to_string(),
                description: "Write the docs".to_string(),
                depends_on: vec!["t2".to_string(), "t1".to_string()],
                ..TaskItem::default()
            },
        ],
        created_at: Utc::now(),
        updated_at: Utc::now(),
    });
    storage.save_session(&session).await.unwrap();

    let promoted = invoke(&tool, "session-1", serde_json::json!({"action": "promote"})).await;
    let created = promoted["created"].as_array().unwrap();
    // Completed t1 is skipped; t2 and t3 promote.
    assert_eq!(created.len(), 2);
    let impl_record = created
        .iter()
        .find(|record| record["title"] == "Implement the store")
        .unwrap();
    assert_eq!(impl_record["status"], "in_progress");
    let docs_record = created
        .iter()
        .find(|record| record["title"] == "Write the docs")
        .unwrap();
    // The t2 dependency is remapped onto the new record id; unpromoted t1 drops.
    assert_eq!(
        docs_record["relations"]["depends_on"],
        serde_json::json!([impl_record["id"]])
    );
}

/// A bridge that records calls: upsert with remind_at syncs schedules onto the
/// record; a terminal transition releases them.
struct RecordingBridge {
    synced: AsyncMutex<Vec<String>>,
    released: AsyncMutex<Vec<String>>,
}

#[async_trait]
impl LedgerScheduleBridge for RecordingBridge {
    async fn sync_record_schedules(&self, record: &LedgerRecord) -> Result<Vec<String>, String> {
        self.synced.lock().await.push(record.id.clone());
        Ok(vec![format!("sched_for_{}", record.id)])
    }

    async fn release_schedules(&self, schedule_ids: &[String]) -> Result<(), String> {
        self.released
            .lock()
            .await
            .extend(schedule_ids.iter().cloned());
        Ok(())
    }
}

#[tokio::test]
async fn schedule_bridge_syncs_on_upsert_and_releases_on_terminal_transition() {
    let dir = tempfile::tempdir().unwrap();
    let (tool, _storage) = build_tool(dir.path());
    let bridge = Arc::new(RecordingBridge {
        synced: AsyncMutex::new(Vec::new()),
        released: AsyncMutex::new(Vec::new()),
    });
    let tool = tool.with_schedule_bridge(bridge.clone());

    let created = invoke(
        &tool,
        "session-1",
        serde_json::json!({
            "action": "upsert",
            "title": "Take medication",
            "kind": "reminder",
            "remind_at": ["2099-01-01T09:00:00Z"]
        }),
    )
    .await;
    let id = created["data"]["record"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        created["data"]["record"]["schedule_ids"],
        serde_json::json!([format!("sched_for_{id}")])
    );
    assert_eq!(bridge.synced.lock().await.len(), 1);

    invoke(
        &tool,
        "session-1",
        serde_json::json!({"action": "transition", "id": id, "status": "cancelled"}),
    )
    .await;
    assert_eq!(
        *bridge.released.lock().await,
        vec![format!("sched_for_{id}")]
    );

    // The record's schedule ids are cleared after release.
    let fetched = invoke(
        &tool,
        "session-1",
        serde_json::json!({"action": "get", "id": id}),
    )
    .await;
    assert!(fetched["data"]["record"]["schedule_ids"]
        .as_array()
        .map(|ids| ids.is_empty())
        .unwrap_or(true));
}
