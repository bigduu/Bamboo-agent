use chrono::Utc;
use tokio::sync::mpsc;

use super::finalize_session;
use crate::runtime::config::AgentLoopConfig;
use crate::runtime::task_context::TaskLoopContext;
use bamboo_agent_core::tools::ToolResult;
use bamboo_agent_core::{AgentEvent, Message, Session};
use bamboo_domain::{
    AgentRuntimeState, AgentStatusState, RuntimeSessionPersistence, Storage, TaskItem,
    TaskItemStatus, TaskList,
};
use bamboo_skills::{SkillManager, SkillStoreConfig};
use bamboo_storage::{LockedSessionStore, SessionStoreV2};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

fn completed_task_list(session_id: &str) -> TaskList {
    TaskList {
        session_id: session_id.to_string(),
        title: "Done".to_string(),
        items: vec![TaskItem {
            id: "done-1".to_string(),
            description: "Completed task".to_string(),
            status: TaskItemStatus::Completed,
            depends_on: Vec::new(),
            notes: String::new(),
            ..TaskItem::default()
        }],
        created_at: Utc::now(),
        updated_at: Utc::now(),
    }
}

struct FailTaskCommit {
    store: Arc<SessionStoreV2>,
    attempted: AtomicBool,
}

struct SaveOnlyTaskPersistence(Arc<SessionStoreV2>);

#[async_trait::async_trait]
impl RuntimeSessionPersistence for SaveOnlyTaskPersistence {
    async fn save_runtime_session(&self, session: &mut Session) -> io::Result<()> {
        self.0.save_session(session).await
    }
}

#[async_trait::async_trait]
impl Storage for FailTaskCommit {
    async fn save_session(&self, session: &Session) -> io::Result<()> {
        self.store.save_session(session).await
    }

    async fn load_session(&self, id: &str) -> io::Result<Option<Session>> {
        self.store.load_session(id).await
    }

    async fn delete_session(&self, id: &str) -> io::Result<bool> {
        self.store.delete_session(id).await
    }

    async fn save_runtime_state(&self, _session: &Session) -> io::Result<()> {
        self.attempted.store(true, Ordering::SeqCst);
        Err(io::Error::other("injected Task commit failure"))
    }
}

#[tokio::test]
async fn finalize_session_emits_complete_when_not_sent_yet() {
    let mut session = Session::new("finalize-session-1", "test-model");
    let (event_tx, mut event_rx) = mpsc::channel(8);

    finalize_session(
        None,
        &mut session,
        &event_tx,
        "finalize-session-1",
        &AgentLoopConfig::default(),
        None,
        false,
        &mut AgentRuntimeState::new("finalize-session-1"),
    )
    .await;

    let event = event_rx.recv().await.expect("complete event expected");
    match event {
        AgentEvent::Complete { usage } => {
            assert_eq!(usage.prompt_tokens, 0);
            assert_eq!(usage.completion_tokens, 0);
            assert_eq!(usage.total_tokens, 0);
        }
        other => panic!("unexpected event: {other:?}"),
    }
}

#[tokio::test]
async fn finalize_session_skips_complete_when_already_sent() {
    let mut session = Session::new("finalize-session-2", "test-model");
    let (event_tx, mut event_rx) = mpsc::channel(8);

    finalize_session(
        None,
        &mut session,
        &event_tx,
        "finalize-session-2",
        &AgentLoopConfig::default(),
        None,
        true,
        &mut AgentRuntimeState::new("finalize-session-2"),
    )
    .await;

    assert!(event_rx.try_recv().is_err());
}

#[tokio::test]
async fn finalize_session_syncs_task_context_and_emits_task_completed() {
    let mut session = Session::new("finalize-session-3", "test-model");
    session.set_task_list(completed_task_list("finalize-session-3"));
    let mut task_context =
        TaskLoopContext::from_session(&session).expect("task context should exist");
    task_context.current_round = 3;

    let (event_tx, mut event_rx) = mpsc::channel(8);

    finalize_session(
        Some(task_context),
        &mut session,
        &event_tx,
        "finalize-session-3",
        &AgentLoopConfig::default(),
        None,
        true,
        &mut AgentRuntimeState::new("finalize-session-3"),
    )
    .await;

    let event = event_rx
        .recv()
        .await
        .expect("task completed event expected");
    match event {
        AgentEvent::TaskListCompleted {
            session_id,
            total_rounds,
            ..
        } => {
            assert_eq!(session_id, "finalize-session-3");
            assert_eq!(total_rounds, 4);
        }
        other => panic!("unexpected event: {other:?}"),
    }

    assert!(session.task_list.is_some());
    assert_eq!(
        session
            .metadata
            .get("task_list_version")
            .map(String::as_str),
        Some("0")
    );
    assert!(event_rx.try_recv().is_err());
}

#[tokio::test]
async fn ordinary_root_commits_progress_with_a_save_only_embedding() {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(SessionStoreV2::new(directory.path().into()).await.unwrap());
    let root = "task-commit-save-only";
    let mut session = Session::new(root, "model");
    let mut list = completed_task_list(root);
    list.items[0].status = TaskItemStatus::InProgress;
    session.set_task_list(list);
    session.set_task_list_version_meta("1");
    store.save_session(&session).await.unwrap();
    let mut context = TaskLoopContext::from_session(&session).unwrap();
    context.update_item_status("done-1", TaskItemStatus::Completed);

    let (tx, mut rx) = mpsc::channel(8);
    finalize_session(
        Some(context),
        &mut session,
        &tx,
        root,
        &AgentLoopConfig {
            persistence: Some(Arc::new(SaveOnlyTaskPersistence(store.clone()))),
            ..Default::default()
        },
        None,
        true,
        &mut AgentRuntimeState::new(root),
    )
    .await;

    let durable = store.load_session(root).await.unwrap().unwrap();
    assert_eq!(
        durable.task_list.as_ref().unwrap().items[0].status,
        TaskItemStatus::Completed,
    );
    let version = durable
        .task_list_version_meta()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert!(matches!(
        rx.try_recv().unwrap(),
        AgentEvent::TaskListUpdated { version: Some(saved), .. } if saved == version
    ));
    assert!(matches!(
        rx.try_recv().unwrap(),
        AgentEvent::TaskListCompleted { version: Some(saved), .. } if saved == version
    ));
}

#[tokio::test]
async fn ordinary_root_normalizes_a_legacy_task_version_before_completion() {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(SessionStoreV2::new(directory.path().into()).await.unwrap());
    let repository = Arc::new(crate::SessionRepository::new(
        Default::default(),
        store.clone(),
        Arc::new(LockedSessionStore::new(store.clone())),
    ));
    let root = "task-commit-legacy-version";
    let mut session = Session::new(root, "model");
    session.set_task_list(completed_task_list(root));
    session.set_todo_list_version_meta("7");
    store.save_session(&session).await.unwrap();
    let mut session = repository.load(root).await.unwrap();
    assert_eq!(session.task_list_version_meta(), None);
    let context = TaskLoopContext::from_session(&session).unwrap();
    assert_eq!(context.version, 7);

    let (tx, mut rx) = mpsc::channel(8);
    finalize_session(
        Some(context),
        &mut session,
        &tx,
        root,
        &AgentLoopConfig {
            persistence: Some(repository.clone()),
            ..Default::default()
        },
        None,
        true,
        &mut AgentRuntimeState::new(root),
    )
    .await;

    assert!(matches!(
        rx.try_recv().unwrap(),
        AgentEvent::TaskListUpdated {
            version: Some(7),
            ..
        }
    ));
    assert!(matches!(
        rx.try_recv().unwrap(),
        AgentEvent::TaskListCompleted {
            version: Some(7),
            ..
        }
    ));
    let cached = repository.load(root).await.unwrap();
    let durable = store.load_session(root).await.unwrap().unwrap();
    for snapshot in [session, cached, durable] {
        assert_eq!(snapshot.task_list_version_meta().as_deref(), Some("7"));
        assert_eq!(
            snapshot.task_list.unwrap().items[0].status,
            TaskItemStatus::Completed,
        );
    }
}

#[tokio::test]
async fn ordinary_root_does_not_publish_completion_when_task_commit_fails() {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(SessionStoreV2::new(directory.path().into()).await.unwrap());
    let failing_store = Arc::new(FailTaskCommit {
        store: store.clone(),
        attempted: AtomicBool::new(false),
    });
    let repository = Arc::new(crate::SessionRepository::new(
        Default::default(),
        failing_store.clone(),
        Arc::new(LockedSessionStore::new(failing_store.clone())),
    ));
    let root = "task-commit-failed";
    let mut session = Session::new(root, "model");
    let mut list = completed_task_list(root);
    list.items[0].status = TaskItemStatus::InProgress;
    session.set_task_list(list);
    store.save_session(&session).await.unwrap();
    let mut session = repository.load(root).await.unwrap();
    let mut context = TaskLoopContext::from_session(&session).unwrap();
    context.update_item_status("done-1", TaskItemStatus::Completed);
    session.add_message(Message::assistant("The run produced a response.", None));
    let (tx, mut rx) = mpsc::channel(8);
    finalize_session(
        Some(context),
        &mut session,
        &tx,
        root,
        &AgentLoopConfig {
            persistence: Some(repository.clone()),
            ..Default::default()
        },
        None,
        true,
        &mut AgentRuntimeState::new(root),
    )
    .await;

    assert!(failing_store.attempted.load(Ordering::SeqCst));
    assert!(rx.try_recv().is_err());
    let cached = repository.load(root).await.unwrap();
    let durable = store.load_session(root).await.unwrap().unwrap();
    for snapshot in [session, cached, durable] {
        assert_eq!(snapshot.task_list_version_meta(), None);
        assert_eq!(
            snapshot.task_list.unwrap().items[0].status,
            TaskItemStatus::InProgress,
        );
        assert_eq!(snapshot.messages.len(), 1);
    }
}

#[tokio::test]
async fn ordinary_root_does_not_finalize_a_replaced_task_plan() {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(SessionStoreV2::new(directory.path().into()).await.unwrap());
    let repository = Arc::new(crate::SessionRepository::new(
        Default::default(),
        store.clone(),
        Arc::new(LockedSessionStore::new(store.clone())),
    ));
    let root = "task-commit-replaced";
    let mut session = Session::new(root, "model");
    let mut list = completed_task_list(root);
    list.items[0].status = TaskItemStatus::InProgress;
    session.set_task_list(list.clone());
    session.set_task_list_version_meta("1");
    store.save_session(&session).await.unwrap();
    let mut session = repository.load(root).await.unwrap();
    let mut context = TaskLoopContext::from_session(&session).unwrap();
    context.track_tool_execution("Read", &ToolResult::text(true, "fixture"), 1);
    context.update_item_status("done-1", TaskItemStatus::Completed);
    assert!(context.is_all_completed());
    assert!(context.version > 2);

    let mut replacement = session.clone();
    list.title = "Replacement plan".into();
    list.items[0].status = TaskItemStatus::Blocked;
    replacement.set_task_list(list);
    replacement.set_task_list_version_meta("2");
    store.save_runtime_state(&replacement).await.unwrap();

    let (tx, mut rx) = mpsc::channel(8);
    finalize_session(
        Some(context),
        &mut session,
        &tx,
        root,
        &AgentLoopConfig {
            persistence: Some(repository.clone()),
            ..Default::default()
        },
        None,
        true,
        &mut AgentRuntimeState::new(root),
    )
    .await;

    assert!(rx.try_recv().is_err());
    let cached = repository.load(root).await.unwrap();
    let durable = store.load_session(root).await.unwrap().unwrap();
    for snapshot in [session, cached, durable] {
        assert_eq!(snapshot.task_list_version_meta().as_deref(), Some("2"));
        let list = snapshot.task_list.unwrap();
        assert_eq!(list.title, "Replacement plan");
        assert_eq!(list.items[0].status, TaskItemStatus::Blocked);
    }
}

#[tokio::test]
async fn finalize_releases_completed_activation_but_retains_suspended_activation() {
    let directory = tempfile::tempdir().expect("tempdir");
    let skill_root = directory.path().join("skills/finalize-demo");
    tokio::fs::create_dir_all(&skill_root)
        .await
        .expect("skill root");
    tokio::fs::write(
        skill_root.join("SKILL.md"),
        "---\nname: finalize-demo\ndescription: finalize\n---\nfinalize\n",
    )
    .await
    .expect("skill");
    let manager = Arc::new(SkillManager::with_config(SkillStoreConfig {
        skills_dir: directory.path().join("skills"),
        ..Default::default()
    }));
    manager.initialize().await.expect("initialize");
    let ids = vec!["finalize-demo".to_string()];
    for session_id in ["completed-pin", "suspended-pin"] {
        manager
            .store()
            .pin_current_activation(session_id, &ids, None)
            .await
            .expect("pin activation");
    }
    let config = AgentLoopConfig {
        skill_manager: Some(manager.clone()),
        ..Default::default()
    };
    let (event_tx, _event_rx) = mpsc::channel(8);
    let mut completed_session = Session::new("completed-pin", "model");
    finalize_session(
        None,
        &mut completed_session,
        &event_tx,
        "completed-pin",
        &config,
        None,
        true,
        &mut AgentRuntimeState::new("completed-pin"),
    )
    .await;
    assert!(manager
        .store()
        .activation_descriptor("completed-pin")
        .await
        .is_none());

    let mut suspended_session = Session::new("suspended-pin", "model");
    let mut suspended_state = AgentRuntimeState::new("suspended-pin");
    suspended_state.status = AgentStatusState::Suspended;
    finalize_session(
        None,
        &mut suspended_session,
        &event_tx,
        "suspended-pin",
        &config,
        None,
        true,
        &mut suspended_state,
    )
    .await;
    assert!(manager
        .store()
        .activation_descriptor("suspended-pin")
        .await
        .is_some());
}
