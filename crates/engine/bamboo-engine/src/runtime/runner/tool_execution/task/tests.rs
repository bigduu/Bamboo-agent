use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tokio::sync::mpsc;

use super::maybe_handle_taskwrite;
use crate::runtime::config::AgentLoopConfig;
use crate::runtime::task_context::TaskLoopContext;
use bamboo_agent_core::storage::Storage;
use bamboo_agent_core::tools::{ToolCall, ToolResult};
use bamboo_agent_core::{AgentEvent, Message, Session};
use bamboo_domain::{AgentRuntimeState, RuntimeSessionPersistence, TaskItemStatus};

#[derive(Default)]
struct RecordingPersistence {
    full_saves: AtomicUsize,
    control_plane_saves: AtomicUsize,
    task_patches: AtomicUsize,
    control_planes: Mutex<Vec<Session>>,
    patched_task_sessions: Mutex<Vec<Session>>,
    sessions: Mutex<HashMap<String, Session>>,
}

impl RecordingPersistence {
    fn seed(&self, session: Session) {
        self.sessions
            .lock()
            .expect("recording persistence lock")
            .insert(session.id.clone(), session);
    }
}

#[async_trait]
impl RuntimeSessionPersistence for RecordingPersistence {
    async fn save_runtime_session(&self, _session: &mut Session) -> io::Result<()> {
        self.full_saves.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn save_runtime_control_plane(&self, session: &mut Session) -> io::Result<()> {
        self.control_plane_saves.fetch_add(1, Ordering::SeqCst);
        self.control_planes
            .lock()
            .expect("recording persistence lock")
            .push(session.clone());
        Ok(())
    }

    async fn update_task_list_control_plane(
        &self,
        session_id: &str,
        task_list: &bamboo_domain::TaskList,
        version: &str,
    ) -> io::Result<bool> {
        self.task_patches.fetch_add(1, Ordering::SeqCst);
        let patched = {
            let mut sessions = self.sessions.lock().expect("recording persistence lock");
            let Some(session) = sessions.get_mut(session_id) else {
                return Ok(false);
            };
            session.set_task_list(task_list.clone());
            session.set_task_list_version_meta(version.to_string());
            session.clone()
        };
        self.patched_task_sessions
            .lock()
            .expect("recorded Task patches lock")
            .push(patched);
        Ok(true)
    }
}

struct RebasingTaskPersistence {
    authoritative_task_list: bamboo_domain::TaskList,
    local_saves: Mutex<Vec<(String, bamboo_domain::TaskList, String)>>,
    root_patches: Mutex<Vec<(String, bamboo_domain::TaskList, String)>>,
    full_saves: AtomicUsize,
}

impl RebasingTaskPersistence {
    fn new(authoritative_task_list: bamboo_domain::TaskList) -> Self {
        Self {
            authoritative_task_list,
            local_saves: Mutex::new(Vec::new()),
            root_patches: Mutex::new(Vec::new()),
            full_saves: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl RuntimeSessionPersistence for RebasingTaskPersistence {
    async fn save_runtime_session(&self, _session: &mut Session) -> io::Result<()> {
        self.full_saves.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn save_runtime_control_plane(&self, session: &mut Session) -> io::Result<()> {
        let candidate = session.task_list.clone().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "candidate Task list is missing",
            )
        })?;
        let candidate_version = session.task_list_version_meta().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "candidate Task version is missing",
            )
        })?;
        self.local_saves
            .lock()
            .expect("local save recording lock")
            .push((session.id.clone(), candidate, candidate_version));

        // Model the real LockedSessionStore conflict-rebase contract: a
        // competing evaluator already made E/v2 durable, so the local A/v1
        // caller is rewritten to that authoritative snapshot before save
        // returns successfully.
        session.set_task_list(self.authoritative_task_list.clone());
        session.set_task_list_version_meta("2");
        Ok(())
    }

    async fn update_task_list_control_plane(
        &self,
        session_id: &str,
        task_list: &bamboo_domain::TaskList,
        version: &str,
    ) -> io::Result<bool> {
        self.root_patches
            .lock()
            .expect("root patch recording lock")
            .push((
                session_id.to_string(),
                task_list.clone(),
                version.to_string(),
            ));
        Ok(true)
    }
}

struct SaveOnlyPersistence {
    full_saves: AtomicUsize,
    storage: Arc<dyn Storage>,
}

#[derive(Default)]
struct FullSessionPersistence {
    full_saves: AtomicUsize,
    full_loads: AtomicUsize,
    sessions: Mutex<HashMap<String, Session>>,
}

impl FullSessionPersistence {
    fn seed(&self, session: Session) {
        self.sessions
            .lock()
            .expect("full-session persistence lock")
            .insert(session.id.clone(), session);
    }

    fn get(&self, session_id: &str) -> Session {
        self.sessions
            .lock()
            .expect("full-session persistence lock")
            .get(session_id)
            .cloned()
            .expect("persisted session")
    }
}

#[async_trait]
impl RuntimeSessionPersistence for FullSessionPersistence {
    async fn save_runtime_session(&self, session: &mut Session) -> io::Result<()> {
        self.full_saves.fetch_add(1, Ordering::SeqCst);
        self.sessions
            .lock()
            .expect("full-session persistence lock")
            .insert(session.id.clone(), session.clone());
        Ok(())
    }

    async fn load_runtime_session(&self, session_id: &str) -> io::Result<Option<Session>> {
        self.full_loads.fetch_add(1, Ordering::SeqCst);
        Ok(self
            .sessions
            .lock()
            .expect("full-session persistence lock")
            .get(session_id)
            .cloned())
    }
}

impl SaveOnlyPersistence {
    fn new(storage: Arc<dyn Storage>) -> Self {
        Self {
            full_saves: AtomicUsize::new(0),
            storage,
        }
    }
}

#[async_trait]
impl RuntimeSessionPersistence for SaveOnlyPersistence {
    async fn save_runtime_session(&self, session: &mut Session) -> io::Result<()> {
        self.full_saves.fetch_add(1, Ordering::SeqCst);
        self.storage.save_session(session).await
    }
}

fn task_call_and_result() -> (ToolCall, ToolResult) {
    (
        ToolCall::function(
            "task-call-1",
            "Task",
            serde_json::json!({
                "tasks": [{
                    "content": "Refactor module",
                    "status": "in_progress",
                    "activeForm": "Refactoring module"
                }]
            })
            .to_string(),
        ),
        ToolResult::text(true, "ok"),
    )
}

fn task_list_value(session: &Session) -> serde_json::Value {
    serde_json::to_value(&session.task_list).expect("serialize task list")
}

async fn check_task_replacement_history(blocked: bool) {
    use bamboo_agent_core::{Tool, ToolCtx, ToolOutcome};
    use bamboo_domain::{TaskBlocker, TaskBlockerKind, TaskEvidence, TaskGraph};
    use bamboo_storage::SessionStoreV2;
    use bamboo_tools::TaskTool;
    use serde_json::json;

    let directory = tempfile::tempdir().unwrap();
    let store = SessionStoreV2::shared_for_test(directory.path()).await;
    let id = "task-replacement";
    let mut session = Session::new(id, "model");
    let mut writes = Vec::new();
    let mut replacement = if blocked {
        let mut plan = TaskTool::task_list_from_args(
            &json!({"tasks":[{"id":"a","content":"Read palette","status":"blocked"}]}),
            id,
        )
        .unwrap();
        plan.items[0].add_blocker(TaskBlocker {
            kind: TaskBlockerKind::ToolFailure,
            summary: "Read failed".into(),
            ..Default::default()
        });
        plan.items[0].push_evidence(TaskEvidence {
            summary: "Missing palette".into(),
            ..Default::default()
        });
        session.set_task_list(plan);
        session.set_task_list_version_meta("1");
        json!({"tasks":[{"content":"Sketch blue","status":"pending"}]})
    } else {
        writes.push(json!({"tasks":[
            {"id":"a","content":"Draw a circle","status":"completed"},
            {"id":"b","content":"Draw a square","status":"pending"}
        ]}));
        writes.push(json!({"updates":[{"id":"a","status":"completed","evidence":"Circle drawn"}]}));
        json!({"tasks":[
            {"content":"Draw a triangle","status":"in_progress"},
            {"content":"Draw a circle","status":"completed"}
        ]})
    };
    let ambiguous = writes.len();
    writes.push(replacement.clone());
    replacement["tasks"][0]["id"] = json!("fresh");
    writes.push(replacement);
    store.save_session(&session).await.unwrap();
    let repository = Arc::new(crate::SessionRepository::new(
        Default::default(),
        store.clone(),
        Arc::new(bamboo_storage::LockedSessionStore::new(store)),
    ));
    let mut session = repository.load(id).await.unwrap();
    let config = AgentLoopConfig {
        persistence: Some(repository),
        ..Default::default()
    };
    let mut context = TaskLoopContext::from_session(&session);
    let (tx, mut rx) = mpsc::channel(4);
    for (index, args) in writes.into_iter().enumerate() {
        let before = task_list_value(&session);
        let version = session.task_list_version_meta();
        let (mut call, _) = task_call_and_result();
        call.function.arguments = args.to_string();
        let ToolOutcome::Completed(validated) = TaskTool::new()
            .invoke(args, ToolCtx::none(call.id.as_str()))
            .await
            .unwrap()
        else {
            panic!("expected a validated Task write")
        };
        let result = maybe_handle_taskwrite(
            &call,
            &validated,
            &mut session,
            id,
            &tx,
            &config,
            &mut context,
        )
        .await
        .unwrap_or(validated);
        let cold = SessionStoreV2::for_test(directory.path()).await;
        let saved = cold.load_session(id).await.unwrap().unwrap();
        assert_eq!(task_list_value(&saved), task_list_value(&session));
        assert_eq!(
            saved.task_list_version_meta(),
            session.task_list_version_meta()
        );
        if index == ambiguous {
            assert!(
                !result.success,
                "unexpected replacement: {}",
                task_list_value(&saved)
            );
            assert!(result.result.contains("id"), "{}", result.result);
            assert!(rx.try_recv().is_err());
            assert_eq!(task_list_value(&saved), before);
            assert_eq!(saved.task_list_version_meta(), version);
            continue;
        }
        assert!(result.success, "{}", result.result);
        let AgentEvent::TaskListUpdated { task_list, version } = rx.try_recv().unwrap() else {
            panic!("expected a saved plan")
        };
        assert_eq!(
            version.map(|v| v.to_string()),
            saved.task_list_version_meta()
        );
        assert_eq!(json!(task_list), task_list_value(&saved));
        if index > ambiguous {
            let fresh = &task_list.items[0];
            assert_eq!(fresh.id, "fresh");
            assert!(fresh.evidence.is_empty() && fresh.blockers.is_empty());
            assert_eq!(fresh.notes, fresh.description);
            assert_eq!(fresh.transitions.len(), usize::from(!blocked));
            if blocked {
                assert!(
                    TaskGraph::new(&task_list.items)
                        .state("fresh")
                        .unwrap()
                        .ready
                );
                assert_eq!(fresh.effective_active_form(), None);
            } else {
                assert_eq!(fresh.effective_active_form(), Some("Draw a triangle"));
                let circle = &task_list.items[1];
                assert_eq!(circle.id, "a");
                assert_eq!(circle.evidence.last().unwrap().summary, "Circle drawn");
                assert_eq!(json!(circle), before["items"][0]);
            }
        }
    }
}

#[tokio::test]
async fn mixed_task_replacement_cannot_move_retained_evidence() {
    check_task_replacement_history(false).await;
}

#[tokio::test]
async fn unrelated_task_replacement_cannot_inherit_a_blocker() {
    check_task_replacement_history(true).await;
}

#[tokio::test]
async fn task_status_updates_publish_the_executing_sessions_plan() {
    use bamboo_agent_core::{Tool, ToolCtx, ToolOutcome};
    use bamboo_domain::{TaskEvidence, TaskEvidenceKind};
    use bamboo_tools::TaskTool;
    use serde_json::json;

    for from_child in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let store = bamboo_storage::SessionStoreV2::shared_for_test(directory.path()).await;
        let (root_id, child_id) = ("task-progress-root", "task-progress-child");
        let mut root = Session::new(root_id, "model");
        root.add_message(Message::user("Make a three-step plan"));
        let mut original = TaskTool::task_list_from_args(
            &json!({ "tasks": [
                {"id":"step1","content":"Verify inputs","status":"pending",
                 "completionCriteria":["Inputs reviewed"]},
                {"id":"step2","content":"Process inputs","status":"pending","dependsOn":["step1"]},
                {"id":"step3","content":"Review collected evidence","status":"in_progress","priority":"high"}
            ] }),
            root_id,
        )
        .unwrap();
        original.items[2].evidence.push(TaskEvidence {
            kind: TaskEvidenceKind::Observation,
            summary: "The output is awaiting review".into(),
            ..Default::default()
        });
        root.set_task_list(original.clone());
        root.set_task_list_version_meta("3");
        store.save_session(&root).await.unwrap();
        let mut executing = if from_child {
            let mut child = Session::new_child(child_id, root_id, "model", "Worker");
            child.add_message(Message::user("Continue the plan"));
            child.set_task_list(original.clone());
            child.set_task_list_version_meta("3");
            store.save_session(&child).await.unwrap();
            child
        } else {
            root
        };
        let mut stale = executing.clone();
        let session_id = executing.id.clone();
        let locked = Arc::new(bamboo_storage::LockedSessionStore::new(store.clone()));
        let repository = Arc::new(crate::SessionRepository::new(
            Default::default(),
            store.clone(),
            locked,
        ));
        repository.load(root_id).await.unwrap();
        repository.load(&session_id).await.unwrap();
        let config = AgentLoopConfig {
            persistence: Some(repository.clone()),
            ..Default::default()
        };
        let (tx, mut rx) = mpsc::channel(4);
        let mut task_context = TaskLoopContext::from_session(&executing);
        task_context.as_mut().unwrap().version = 8;
        let (mut read, _) = task_call_and_result();
        read.function.name = "Read".into();
        for round in 1..=4 {
            super::track_task_progress(
                &mut task_context,
                &tx,
                &executing,
                &read,
                &ToolResult::text(true, "Read the retained findings"),
                round,
            )
            .await;
        }
        let observed = std::iter::from_fn(|| rx.try_recv().ok()).last().unwrap();
        let AgentEvent::TaskListItemProgress {
            item: Some(live),
            version: live_version,
            ..
        } = observed
        else {
            panic!("expected live evidence from Read before the Task update");
        };
        assert_eq!(live.id, "step3");
        assert!(live_version > 8);
        let tracker = task_context.as_ref().unwrap();
        let inferred = tracker.task_item_snapshot("step3").unwrap();
        let inferred_version = tracker.version;
        assert_eq!(live.status, TaskItemStatus::InProgress);
        assert_eq!(live.evidence.len(), 5);
        assert_eq!(inferred.status, TaskItemStatus::InProgress);
        let args = json!({ "updates": [
            {"id":"step1","status":"completed","criteriaMet":["c1"], "evidence":"Verified inputs"},
            {"id":"step2","status":"in_progress"}
        ] });
        let (mut tool_call, _) = task_call_and_result();
        tool_call.function.arguments = args.to_string();
        let ToolOutcome::Completed(validated) = TaskTool::new()
            .invoke(args, ToolCtx::none(tool_call.id.as_str()))
            .await
            .unwrap()
        else {
            panic!("Task should accept a status update");
        };
        let result = maybe_handle_taskwrite(
            &tool_call,
            &validated,
            &mut executing,
            &session_id,
            &tx,
            &config,
            &mut task_context,
        )
        .await
        .unwrap();
        assert!(result.success, "{}", result.result);
        assert!(result.result.contains("3 steps"));
        let AgentEvent::TaskListUpdated { task_list, version } = rx.try_recv().unwrap() else {
            panic!("expected the committed full plan");
        };
        let committed_version = inferred_version + 1;
        assert_eq!(version, Some(committed_version));
        assert_eq!(task_list.session_id, session_id);
        assert_eq!(task_list.created_at, original.created_at);
        assert_eq!(task_list.items[0].status, TaskItemStatus::Completed);
        assert_eq!(task_list.items[0].completion_criteria, ["Inputs reviewed"]);
        assert_eq!(
            task_list.items[0].evidence.last().unwrap().summary,
            "Verified inputs"
        );
        assert_eq!(task_list.items[1].status, TaskItemStatus::InProgress);
        assert_eq!(task_list.items[1].depends_on, ["step1"]);
        assert_eq!(
            serde_json::to_value(&task_list.items[2]).unwrap(),
            serde_json::to_value(&inferred).unwrap(),
        );
        let task_context = task_context.as_ref().unwrap();
        assert!(!task_context.task_list_dirty);
        assert_eq!(task_context.items[2].tool_calls.len(), 4);
        assert_eq!(task_context.items[2].status, TaskItemStatus::InProgress);
        assert_eq!(
            serde_json::to_value(task_context.to_task_list_with_title(&task_list.title)).unwrap(),
            serde_json::to_value(&task_list).unwrap(),
            "normal finalization must preserve the committed plan at the same version",
        );
        let committed = serde_json::to_value(task_list).unwrap();
        // A stale runner with a higher live event version still cannot apply
        // its edits over the committed generation.
        let mut stale_context = TaskLoopContext::from_session(&stale);
        stale_context.as_mut().unwrap().version = 20;
        let refusal = maybe_handle_taskwrite(
            &tool_call,
            &validated,
            &mut stale,
            &session_id,
            &tx,
            &config,
            &mut stale_context,
        )
        .await
        .unwrap();
        assert!(!refusal.success);
        assert!(refusal.result.contains("Task list changed"));
        assert!(refusal
            .result
            .contains(&format!("task_list_version={committed_version}")));
        assert_eq!(stale.task_list_version_meta().as_deref(), Some("3"));
        assert!(rx.try_recv().is_err());
        let committed_version = committed_version.to_string();
        for snapshot in [
            store.expect_session(&session_id).await,
            repository.load(&session_id).await.unwrap(),
        ] {
            assert_eq!(snapshot.messages.len(), 1);
            assert_eq!(
                snapshot.task_list_version_meta().as_deref(),
                Some(committed_version.as_str())
            );
            assert_eq!(task_list_value(&snapshot), committed);
        }
        if from_child {
            let original = serde_json::to_value(&original).unwrap();
            let durable = store.expect_session(root_id).await;
            let cached = repository.load(root_id).await.unwrap();
            assert_eq!(durable.messages.len(), 1);
            assert_eq!(durable.task_list_version_meta().as_deref(), Some("3"));
            assert_eq!(task_list_value(&durable), original);
            assert_eq!(task_list_value(&cached), original);
        }
    }
}

#[tokio::test]
async fn task_status_updates_keep_a_concurrent_change_after_the_session_rebases() {
    use bamboo_domain::{TaskEvidence, TaskEvidenceKind};
    use bamboo_tools::TaskTool;
    use serde_json::json;

    let directory = tempfile::tempdir().unwrap();
    let data = directory.path().to_path_buf();
    let store = bamboo_storage::SessionStoreV2::shared_for_test(data.clone()).await;
    let mut session = Session::new("task-progress-rebase-root", "model");
    session.set_task_list(
        TaskTool::task_list_from_args(
            &json!({"tasks":[
                {"id":"step1","content":"Write the draft","status":"pending"},
                {"id":"step2","content":"Review the draft","status":"in_progress"}
            ]}),
            &session.id,
        )
        .unwrap(),
    );
    session.set_task_list_version_meta("3");
    store.save_session(&session).await.unwrap();
    let mut tracker = TaskLoopContext::from_session(&session);
    tracker.as_mut().unwrap().version = 20;

    let second_store = bamboo_storage::SessionStoreV2::for_test(data).await;
    let mut winner = session.clone();
    winner.set_task_list_version_meta("4");
    let item = &mut winner.task_list.as_mut().unwrap().items[1];
    item.status = TaskItemStatus::Completed;
    item.evidence.push(TaskEvidence {
        kind: TaskEvidenceKind::Observation,
        summary: "Concurrent review kept".into(),
        ..Default::default()
    });
    let expected = serde_json::to_value(item).unwrap();
    second_store.save_runtime_state(&winner).await.unwrap();

    let repository = Arc::new(crate::SessionRepository::new(
        Default::default(),
        store.clone(),
        Arc::new(bamboo_storage::LockedSessionStore::new(store.clone())),
    ));
    let config = AgentLoopConfig {
        persistence: Some(repository.clone()),
        ..Default::default()
    };
    let (tx, mut rx) = mpsc::channel(2);
    let (mut call, validated) = task_call_and_result();
    call.function.arguments =
        json!({"updates":[{"id":"step1","status":"in_progress"}]}).to_string();
    let session_id = session.id.clone();

    let unavailable = AgentLoopConfig {
        persistence: Some(Arc::new(SaveOnlyPersistence::new(store.clone()))),
        ..Default::default()
    };
    for (writer, reports_version) in [(&unavailable, false), (&config, true)] {
        let result = maybe_handle_taskwrite(
            &call,
            &validated,
            &mut session,
            &session_id,
            &tx,
            writer,
            &mut tracker,
        )
        .await
        .unwrap();
        assert!(!result.success);
        assert!(result.result.contains("Reload the current plan"));
        assert_eq!(
            result.result.contains("task_list_version="),
            reports_version
        );
        if reports_version {
            assert!(result.result.contains("task_list_version=4"));
        }
        assert_eq!(session.task_list_version_meta().as_deref(), Some("3"));
        assert!(rx.try_recv().is_err());
    }

    // Only an explicit refresh followed by a new attempt can commit.
    repository.save_runtime_session(&mut session).await.unwrap();
    assert_eq!(session.task_list_version_meta().as_deref(), Some("4"));
    assert!(!tracker.as_ref().unwrap().matches_task_plan(&session));

    let result = maybe_handle_taskwrite(
        &call,
        &validated,
        &mut session,
        &session_id,
        &tx,
        &config,
        &mut tracker,
    )
    .await
    .unwrap();
    assert!(result.success, "{}", result.result);
    let AgentEvent::TaskListUpdated { task_list, version } = rx.try_recv().unwrap() else {
        panic!("expected a committed Task snapshot");
    };
    assert_eq!(version, Some(21));
    assert_eq!(serde_json::to_value(&task_list.items[1]).unwrap(), expected);
    assert!(tracker.as_ref().unwrap().matches_task_plan(&session));
    let saved = store.expect_session(&session_id).await;
    assert_eq!(
        task_list_value(&saved),
        serde_json::to_value(task_list).unwrap()
    );
}

#[tokio::test]
async fn ticket_task_projection_never_patches_root_or_session_authority() {
    let mut fixture = crate::ticket_worker_plan::tests::Fixture::new();
    let plan = Arc::new(fixture.plan());
    plan.bind_session(&mut fixture.session).unwrap();
    let (tool_call, result) = task_call_and_result();
    let persistence = Arc::new(RecordingPersistence::default());
    let mut config = AgentLoopConfig {
        persistence: Some(persistence.clone()),
        ..Default::default()
    };
    config.bind_ticket_worker_plan(plan);
    let result = super::maybe_apply_ticket_task(&tool_call, &result, &mut fixture.session, &config)
        .await
        .unwrap();
    assert!(result.success, "{}", result.result);
    let (tx, mut rx) = mpsc::channel(4);
    let mut context = None;
    maybe_handle_taskwrite(
        &tool_call,
        &result,
        &mut fixture.session,
        "fixture-child",
        &tx,
        &config,
        &mut context,
    )
    .await;
    assert_eq!(persistence.task_patches.load(Ordering::SeqCst), 0);
    assert_eq!(persistence.control_plane_saves.load(Ordering::SeqCst), 0);
    assert_eq!(persistence.full_saves.load(Ordering::SeqCst), 0);
    assert!(context.is_none(), "Work status changes only via LocalPlan");
    assert!(
        TaskLoopContext::from_session(&fixture.session).is_none(),
        "reloading the committed plan does not enable automatic progress"
    );
    assert!(matches!(
        rx.try_recv(),
        Ok(AgentEvent::TaskListUpdated {
            version: Some(1),
            ..
        })
    ));
    assert_eq!(
        fixture.service.published().unwrap().1.assignments[&fixture.assignment]
            .plan
            .plan_revision,
        1
    );
}

#[tokio::test]
async fn forged_ticket_marker_fails_closed_without_runtime_capability() {
    let (call, result) = task_call_and_result();
    let mut child = Session::new_child("forged", "root", "model", "forged");
    child.metadata.insert(
        crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY.into(),
        "guessed-assignment".into(),
    );
    let rejected =
        super::maybe_apply_ticket_task(&call, &result, &mut child, &AgentLoopConfig::default())
            .await
            .unwrap();
    assert!(!rejected.success);
    assert!(child.task_list.is_none());
}

#[tokio::test]
async fn root_taskwrite_uses_control_plane_save_and_preserves_event_and_context_behavior() {
    let (tool_call, result) = task_call_and_result();

    let mut session = Session::new("session-1", "model");
    let mut task_context: Option<TaskLoopContext> = None;
    let (tx, mut rx) = mpsc::channel(4);
    let persistence = Arc::new(RecordingPersistence::default());
    let config = AgentLoopConfig {
        persistence: Some(persistence.clone()),
        ..Default::default()
    };

    maybe_handle_taskwrite(
        &tool_call,
        &result,
        &mut session,
        "session-1",
        &tx,
        &config,
        &mut task_context,
    )
    .await;

    let task_list = session.task_list.as_ref().expect("task list should be set");
    assert_eq!(task_list.items.len(), 1);
    assert_eq!(task_list.items[0].status, TaskItemStatus::InProgress);
    assert_eq!(session.task_list_version_meta().as_deref(), Some("1"));
    assert!(
        task_context
            .as_ref()
            .is_some_and(|context| context.task_list_dirty),
        "Task context must still be reinitialized and marked dirty"
    );
    assert_eq!(persistence.full_saves.load(Ordering::SeqCst), 0);
    assert_eq!(persistence.control_plane_saves.load(Ordering::SeqCst), 1);
    assert_eq!(
        persistence
            .control_planes
            .lock()
            .expect("recorded control planes")
            .as_slice()
            .first()
            .map(|saved| saved.id.as_str()),
        Some("session-1")
    );

    let event = rx.recv().await.expect("task update event");
    match event {
        AgentEvent::TaskListUpdated { task_list, .. } => {
            assert_eq!(task_list.items.len(), 1);
        }
        other => panic!("unexpected event: {other:?}"),
    }
}

#[tokio::test]
async fn child_taskwrite_saves_only_its_own_control_plane() {
    let (tool_call, result) = task_call_and_result();
    let mut root = Session::new("root-1", "model");
    root.add_message(Message::user("durable root history"));

    let persistence = Arc::new(RecordingPersistence::default());
    persistence.seed(root);
    let config = AgentLoopConfig {
        persistence: Some(persistence.clone()),
        ..Default::default()
    };

    let mut child = Session::new_child("child-1", "root-1", "model", "Child");
    child.add_message(Message::user("live child history"));
    let mut task_context: Option<TaskLoopContext> = None;
    let (tx, mut rx) = mpsc::channel(4);

    maybe_handle_taskwrite(
        &tool_call,
        &result,
        &mut child,
        "child-1",
        &tx,
        &config,
        &mut task_context,
    )
    .await;

    assert_eq!(persistence.full_saves.load(Ordering::SeqCst), 0);
    assert_eq!(
        persistence.control_plane_saves.load(Ordering::SeqCst),
        1,
        "the executing child must use a control-plane save"
    );
    assert_eq!(
        persistence.task_patches.load(Ordering::SeqCst),
        0,
        "the Child must not patch the Root"
    );

    {
        let saves = persistence
            .control_planes
            .lock()
            .expect("recorded control planes");
        let child_save = saves
            .iter()
            .find(|saved| saved.id == "child-1")
            .expect("child control-plane save");
        let patches = persistence
            .patched_task_sessions
            .lock()
            .expect("recorded Task patches");
        assert!(patches.is_empty());
        assert_eq!(child_save.task_list_version_meta().as_deref(), Some("1"));
        assert_eq!(child_save.task_list.as_ref().unwrap().session_id, "child-1");
    }

    assert!(
        task_context
            .as_ref()
            .is_some_and(|context| context.task_list_dirty),
        "Task context must still be reinitialized and marked dirty"
    );
    assert!(matches!(
        rx.recv().await,
        Some(AgentEvent::TaskListUpdated { .. })
    ));
    let mut read = tool_call;
    read.function.name = "Read".into();
    for round in 1..=4 {
        super::track_task_progress(&mut task_context, &tx, &child, &read, &result, round).await;
    }
    let mut last_progress = None;
    while let Ok(event) = rx.try_recv() {
        if let AgentEvent::TaskListItemProgress {
            session_id, status, ..
        } = event
        {
            assert_eq!(session_id, "child-1");
            last_progress = Some(status);
        }
    }
    assert_eq!(last_progress, Some(TaskItemStatus::InProgress));
}

#[tokio::test]
async fn child_taskwrite_publishes_the_rebased_local_snapshot() {
    let root_id = "rebased-task-root";
    let child_id = "rebased-task-child";
    let now = chrono::Utc::now();
    let authoritative_task_list = bamboo_domain::TaskList::at(
        child_id.to_string(),
        "Evaluator authority".to_string(),
        vec![bamboo_domain::TaskItem::new(
            "evaluated-task".to_string(),
            "Evaluator-owned task".to_string(),
            TaskItemStatus::Completed,
        )],
        now,
    );
    let persistence = Arc::new(RebasingTaskPersistence::new(
        authoritative_task_list.clone(),
    ));
    let config = AgentLoopConfig {
        persistence: Some(persistence.clone()),
        ..Default::default()
    };
    let mut child = Session::new_child(child_id, root_id, "model", "Child");
    let mut task_context = None;
    let (tx, mut rx) = mpsc::channel(4);
    let (tool_call, result) = task_call_and_result();

    maybe_handle_taskwrite(
        &tool_call,
        &result,
        &mut child,
        child_id,
        &tx,
        &config,
        &mut task_context,
    )
    .await;

    let local_saves = persistence
        .local_saves
        .lock()
        .expect("local save recording lock")
        .clone();
    assert_eq!(local_saves.len(), 1);
    let (saved_child_id, stale_candidate, stale_version) = &local_saves[0];
    assert_eq!(saved_child_id, child_id);
    assert_eq!(stale_version, "1");
    assert_eq!(stale_candidate.items[0].description, "Refactor module");
    assert_ne!(
        serde_json::to_value(stale_candidate).expect("serialize stale candidate"),
        serde_json::to_value(&authoritative_task_list).expect("serialize authority")
    );

    let root_patches = persistence
        .root_patches
        .lock()
        .expect("root patch recording lock")
        .clone();
    assert!(root_patches.is_empty());
    assert_eq!(persistence.full_saves.load(Ordering::SeqCst), 0);

    assert_eq!(child.task_list_version_meta().as_deref(), Some("2"));
    assert_eq!(
        serde_json::to_value(&child.task_list).expect("serialize live child Task list"),
        serde_json::to_value(Some(&authoritative_task_list)).expect("serialize authority")
    );
    let context = task_context.expect("rebased Task context");
    assert!(context.task_list_dirty);
    assert_eq!(context.version, 2);
    assert_eq!(
        serde_json::to_value(
            context.to_task_list_with_title(authoritative_task_list.title.clone())
        )
        .expect("serialize Task context"),
        serde_json::to_value(&authoritative_task_list).expect("serialize authority")
    );
    let event_task_list = match rx.recv().await.expect("rebased Task event") {
        AgentEvent::TaskListUpdated { task_list, version } => {
            assert_eq!(version, Some(2));
            task_list
        }
        other => panic!("unexpected event: {other:?}"),
    };
    assert_eq!(
        serde_json::to_value(event_task_list).expect("serialize Task event"),
        serde_json::to_value(authoritative_task_list).expect("serialize authority")
    );
}

#[tokio::test]
async fn child_taskwrite_custom_fallback_full_load_and_save_preserve_message_histories() {
    let directory = tempfile::tempdir().expect("tempdir");
    let store = bamboo_storage::SessionStoreV2::shared_for_test(directory.path()).await;
    let mut root = Session::new("fallback-root", "model");
    root.add_message(Message::user("root history must survive"));
    store.save_session(&root).await.expect("seed root");

    let storage: Arc<dyn Storage> = store.clone();
    let persistence = Arc::new(SaveOnlyPersistence::new(storage.clone()));
    let mut child = Session::new_child("fallback-child", "fallback-root", "model", "Child");
    child.add_message(Message::user("child history must survive"));
    let config = AgentLoopConfig {
        storage: Some(storage),
        persistence: Some(persistence.clone()),
        ..Default::default()
    };
    let mut task_context = None;
    let (tx, _rx) = mpsc::channel(4);
    let (tool_call, result) = task_call_and_result();

    maybe_handle_taskwrite(
        &tool_call,
        &result,
        &mut child,
        "fallback-child",
        &tx,
        &config,
        &mut task_context,
    )
    .await;

    assert_eq!(
        persistence.full_saves.load(Ordering::SeqCst),
        1,
        "default control-plane fallback saves only the Child"
    );
    let saved_child = store
        .load_session("fallback-child")
        .await
        .expect("load child")
        .expect("saved child");
    let saved_root = store
        .load_session("fallback-root")
        .await
        .expect("load root")
        .expect("saved root");
    assert_eq!(saved_child.messages.len(), 1);
    assert_eq!(
        saved_child.messages[0].content,
        "child history must survive"
    );
    assert_eq!(saved_root.messages.len(), 1);
    assert_eq!(saved_root.messages[0].content, "root history must survive");
    assert_eq!(
        saved_child.task_list.as_ref().unwrap().session_id,
        saved_child.id
    );
    assert!(saved_root.task_list.is_none());
    assert!(saved_root.task_list_version_meta().is_none());
}

#[tokio::test]
async fn child_taskwrite_default_atomic_port_preserves_custom_full_session_state() {
    let persistence = Arc::new(FullSessionPersistence::default());
    let mut root = Session::new("default-port-root", "model");
    root.add_message(Message::user("root history"));
    root.agent_runtime_state = Some(AgentRuntimeState::new("root-runtime"));
    persistence.seed(root);

    let mut child = Session::new_child("default-port-child", "default-port-root", "model", "Child");
    child.add_message(Message::user("child history"));
    let config = AgentLoopConfig {
        persistence: Some(persistence.clone()),
        ..Default::default()
    };
    let mut task_context = None;
    let (tx, _rx) = mpsc::channel(4);
    let (tool_call, result) = task_call_and_result();

    maybe_handle_taskwrite(
        &tool_call,
        &result,
        &mut child,
        "default-port-child",
        &tx,
        &config,
        &mut task_context,
    )
    .await;

    assert_eq!(persistence.full_loads.load(Ordering::SeqCst), 0);
    assert_eq!(
        persistence.full_saves.load(Ordering::SeqCst),
        1,
        "the executing Child uses the full-save default"
    );
    let saved_root = persistence.get("default-port-root");
    assert_eq!(saved_root.messages.len(), 1);
    assert_eq!(
        saved_root
            .agent_runtime_state
            .as_ref()
            .map(|state| state.run_id.as_str()),
        Some("root-runtime")
    );
    assert!(saved_root.task_list_version_meta().is_none());
    assert!(saved_root.task_list.is_none());
    assert_eq!(
        task_list_value(&persistence.get("default-port-child")),
        task_list_value(&child)
    );
}

#[tokio::test]
async fn child_task_control_planes_reload_without_rewriting_history_or_unrelated_root_state() {
    let directory = tempfile::tempdir().expect("tempdir");
    let store = bamboo_storage::SessionStoreV2::shared_for_test(directory.path()).await;
    let mut durable_root = Session::new("reload-root", "model");
    durable_root.add_message(Message::user("durable root transcript"));
    durable_root.agent_runtime_state = Some(AgentRuntimeState::new("latest-root-run"));
    durable_root
        .metadata
        .insert("durable.unrelated".to_string(), "keep".to_string());
    store.save_session(&durable_root).await.expect("seed root");

    let mut durable_child = Session::new_child("reload-child", "reload-root", "model", "Child");
    durable_child.add_message(Message::user("durable child transcript"));
    store
        .save_session(&durable_child)
        .await
        .expect("seed child");

    let locked = Arc::new(bamboo_storage::LockedSessionStore::new(store.clone()));
    let repository =
        crate::SessionRepository::new(Default::default(), store.clone(), locked.clone());
    repository
        .load("reload-root")
        .await
        .expect("backfill root cache");
    repository
        .load("reload-child")
        .await
        .expect("backfill child cache");
    {
        let cached_root = repository.cache().get("reload-root").expect("cached root");
        cached_root.update(|session| {
            session
                .metadata
                .insert("cache.concurrent".to_string(), "preserve".to_string());
        });
    }

    let mut live_child = durable_child.clone();
    live_child.add_message(Message::assistant(
        "uncheckpointed child message must not be rewritten by Task",
        None,
    ));
    let config = AgentLoopConfig {
        storage: Some(store.clone()),
        persistence: Some(Arc::new(repository.clone())),
        ..Default::default()
    };
    let mut task_context = None;
    let (tx, mut rx) = mpsc::channel(4);
    let (tool_call, result) = task_call_and_result();

    maybe_handle_taskwrite(
        &tool_call,
        &result,
        &mut live_child,
        "reload-child",
        &tx,
        &config,
        &mut task_context,
    )
    .await;

    let reloaded_root = store
        .load_session("reload-root")
        .await
        .expect("normal root reload")
        .expect("root exists");
    let reloaded_child = store
        .load_session("reload-child")
        .await
        .expect("normal child reload")
        .expect("child exists");
    assert_eq!(
        task_list_value(&reloaded_root),
        task_list_value(&durable_root)
    );
    assert_eq!(
        task_list_value(&reloaded_child),
        task_list_value(&live_child)
    );
    assert_eq!(
        reloaded_root.task_list_version_meta(),
        durable_root.task_list_version_meta()
    );
    assert_eq!(
        reloaded_child.task_list_version_meta().as_deref(),
        Some("1")
    );
    assert_eq!(
        reloaded_root.messages.len(),
        1,
        "Child Task writes must preserve Root history"
    );
    assert_eq!(reloaded_root.messages[0].content, "durable root transcript");
    assert_eq!(
        reloaded_child.messages.len(),
        1,
        "child control-plane save must not write its uncheckpointed message"
    );
    assert_eq!(
        reloaded_child.messages[0].content,
        "durable child transcript"
    );
    assert_eq!(
        reloaded_root
            .agent_runtime_state
            .as_ref()
            .map(|state| state.run_id.as_str()),
        Some("latest-root-run")
    );
    assert_eq!(
        reloaded_root
            .metadata
            .get("durable.unrelated")
            .map(String::as_str),
        Some("keep")
    );

    let cached_root = repository
        .load("reload-root")
        .await
        .expect("cache-visible root");
    assert_eq!(
        task_list_value(&cached_root),
        task_list_value(&durable_root)
    );
    assert_eq!(
        cached_root.messages.len(),
        1,
        "atomic Task cache patch must preserve the cached transcript"
    );
    assert_eq!(
        cached_root
            .metadata
            .get("cache.concurrent")
            .map(String::as_str),
        Some("preserve"),
        "atomic Task cache patch must preserve concurrent unrelated fields"
    );
    assert_eq!(
        cached_root
            .agent_runtime_state
            .as_ref()
            .map(|state| state.run_id.as_str()),
        Some("latest-root-run")
    );
    assert!(task_context
        .as_ref()
        .is_some_and(|context: &TaskLoopContext| context.task_list_dirty));
    assert!(matches!(
        rx.recv().await,
        Some(AgentEvent::TaskListUpdated { .. })
    ));
}

#[tokio::test]
async fn maybe_handle_taskwrite_ignores_non_task_calls() {
    let tool_call = ToolCall::function("read-call-1", "Read", "{}");
    let result = ToolResult::text(true, "ok");

    let mut session = Session::new("session-1", "model");
    let mut task_context: Option<TaskLoopContext> = None;
    let (tx, mut rx) = mpsc::channel(4);

    maybe_handle_taskwrite(
        &tool_call,
        &result,
        &mut session,
        "session-1",
        &tx,
        &AgentLoopConfig::default(),
        &mut task_context,
    )
    .await;

    assert!(session.task_list.is_none());
    assert!(task_context.is_none());
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn task_write_returns_refs_for_saved_steps_and_accepts_separate_evidence() {
    use bamboo_agent_core::{Tool, ToolCtx, ToolOutcome};
    use bamboo_tools::TaskTool;
    use serde_json::json;

    let mut session = Session::new("session-1", "model");
    let mut context = None;
    let (tx, mut rx) = mpsc::channel(4);
    let config = AgentLoopConfig::default();
    let (mut call, _) = task_call_and_result();
    let mut args = json!({"tasks":[{
        "content":"Verify", "status":"pending",
        "completionCriteria":["  中文 | 条件  ", "", "中文 | 条件", "tests passed"]
    }]});
    for round in 0..2 {
        call.function.arguments = args.to_string();
        let ToolOutcome::Completed(validated) = TaskTool::new()
            .invoke(args.clone(), ToolCtx::none(call.id.as_str()))
            .await
            .unwrap()
        else {
            panic!("invalid Task result")
        };
        let saved = maybe_handle_taskwrite(
            &call,
            &validated,
            &mut session,
            "session-1",
            &tx,
            &config,
            &mut context,
        )
        .await
        .expect("saved Task result");
        assert!(saved.success, "{}", saved.result);
        let AgentEvent::TaskListUpdated { task_list, .. } = rx.try_recv().unwrap() else {
            panic!("missing plan")
        };
        let item = &task_list.items[0];
        if round == 0 {
            let details: serde_json::Value =
                serde_json::from_str(saved.result.lines().last().unwrap()).unwrap();
            let step = &details["steps"][0];
            assert_eq!(step["id"], item.id);
            assert_eq!(step["criterionIds"], json!(["c1", "c2"]));
            assert_eq!(
                step["completionCriteria"],
                json!(["中文 | 条件", "tests passed"])
            );
            args = json!({"updates":[{
                "id":step["id"], "status":"completed", "criteriaMet":step["criterionIds"], "evidence":"CI #42"
            }]});
        } else {
            assert_eq!(item.status, TaskItemStatus::Completed);
            assert_eq!(item.evidence.len(), 1);
            assert_eq!(item.evidence[0].summary, "CI #42");
            assert_eq!(
                session.task_list.as_ref().unwrap().items[0].evidence,
                item.evidence
            );
        }
    }
}

#[tokio::test]
async fn replan_moves_method_without_detaching_the_registered_requirement() {
    for method_field in ["approach", "activeForm"] {
        check_replan_method_write(method_field, false).await;
        check_replan_method_write(method_field, true).await;
    }
}

async fn check_replan_method_write(method_field: &str, repeat_outcome: bool) {
    use bamboo_domain::{ConditionWait, TaskEvidence};
    use bamboo_orchestration::delivery_targets as targets;
    use bamboo_tools::TaskTool;
    use serde_json::json;
    let mut session = Session::new("replan", "test");
    let mut plan=TaskTool::task_list_from_args(&json!({"tasks":[
        {"id":"deliver","content":"Export all rows","completionCriteria":["Owner confirms"],"status":"pending"},
        {"id":"second","content":"Check counts","status":"pending"},
        {"id":"live","content":"private outcome","status":"in_progress"}
    ]}), &session.id).unwrap();
    plan.items[0].push_evidence(TaskEvidence {
        summary: "earlier sample".into(),
        ..Default::default()
    });
    session.set_task_list(plan);
    session.set_task_list_version_meta("5");
    let requirement:ConditionWait=serde_json::from_value(json!({
        "delivery":true,"delivery_task":"deliver","deadline_ms":30000,
        "delivery_v3":{"id":"integrity","revision":1,"background":true,"source":{"provider":"host"}},
        "conditions":[{"kind":"process_succeeded","target":"owned-check"}]
    })).unwrap();
    targets::register(&mut session, &requirement, chrono::Utc::now()).unwrap();
    let lease = targets::pending(&session);
    assert_eq!(lease.len(), 1);
    let directory = tempfile::tempdir().unwrap();
    let store = bamboo_storage::SessionStoreV2::shared_for_test(directory.path()).await;
    store.save_session(&session).await.unwrap();
    let repository = Arc::new(crate::SessionRepository::new(
        Default::default(),
        store.clone(),
        Arc::new(bamboo_storage::LockedSessionStore::new(store.clone())),
    ));
    let mut session = repository.load("replan").await.unwrap();
    let config = AgentLoopConfig {
        persistence: Some(repository),
        ..Default::default()
    };
    let mut tracker = TaskLoopContext::from_session(&session);
    let (tx, mut rx) = mpsc::channel(8);
    let (mut call, result) = task_call_and_result();
    let mut edit = json!({"replan":{"expected_version":5,"reason":"quota","changes":[
        {"id":"deliver",(method_field):"Stream smaller batches","priority":"high","dependsOn":["preflight"]},
        {"id":"preflight","content":"Check available space","parentId":"second"}
    ]}});
    if repeat_outcome {
        let step = &mut edit["replan"]["changes"][0];
        step["content"] = json!("Export all rows");
        step["completionCriteria"] = json!(["Owner confirms"]);
    }
    // A rejected batch must not consume the revision needed by its valid subset.
    let mut mixed = edit.clone();
    mixed["replan"]["changes"]
        .as_array_mut()
        .unwrap()
        .push(json!({"id":"live",(method_field):"private method"}));
    call.function.arguments = mixed.to_string();
    let before = json!(session.task_list);
    let rejected = maybe_handle_taskwrite(
        &call,
        &result,
        &mut session,
        "replan",
        &tx,
        &config,
        &mut tracker,
    )
    .await
    .unwrap();
    assert!(!rejected.success);
    for fragment in [
        "replan.changes[2]",
        "step 'live'",
        "in_progress",
        "omit this change",
    ] {
        assert!(rejected.result.contains(fragment), "{}", rejected.result);
    }
    assert!(!rejected.result.contains("private"));
    assert!(rx.try_recv().is_err());
    let unchanged = store.expect_session("replan").await;
    for current in [&session, &unchanged] {
        assert_eq!(current.task_list_version_meta().as_deref(), Some("5"));
        assert_eq!(json!(current.task_list), before);
        assert_eq!(targets::pending(current), lease);
    }
    for (i,args) in [edit.clone(),edit,json!({"tasks":[{"content":"rewrite","status":"completed"}]}),
        json!({"replan":{"expected_version":6,"reason":"weaken","changes":[{"id":"deliver","completionCriteria":[]}]}})].into_iter().enumerate() {
        call.function.arguments=args.to_string();
        let outcome=maybe_handle_taskwrite(&call,&result,&mut session,"replan",&tx,&config,&mut tracker).await.unwrap();
        assert_eq!(outcome.success,i==0,"{}",outcome.result);
        if i == 1 {
            assert!(outcome.result.contains("Stale Task revision"));
        }
        assert_eq!(targets::pending(&session),lease);
    }
    assert!(matches!(
        rx.try_recv(),
        Ok(AgentEvent::TaskListUpdated {
            version: Some(6),
            ..
        })
    ));
    assert!(rx.try_recv().is_err());
    let saved = store.expect_session("replan").await;
    assert_eq!(targets::pending(&saved), lease);
    let list = saved.task_list.unwrap();
    let item = &list.items[0];
    assert_eq!(item.description, "Export all rows");
    assert_eq!(item.active_form.as_deref(), Some("Stream smaller batches"));
    assert_eq!(item.completion_criteria, ["Owner confirms"]);
    assert_eq!(item.evidence[0].summary, "earlier sample");
    let added = list
        .items
        .iter()
        .find(|item| item.id == "preflight")
        .unwrap();
    assert_eq!(added.parent_id.as_deref(), Some("second"));
}
