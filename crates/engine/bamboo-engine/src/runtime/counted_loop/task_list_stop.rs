use std::time::Duration;

use bamboo_agent_core::Session;
use bamboo_domain::{Storage, TaskItemStatus};
use serde::{Deserialize, Serialize};

const MAX_TASK_ITEMS: usize = 1024;
const TASK_READ_TIMEOUT: Duration = Duration::from_secs(5);

/// The Task-list condition and its latest observation for one loop generation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskListStop {
    pub last_observation: Option<TaskListStopObservation>,
}

/// A decision based on the committed Task view at an iteration boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskListStopObservation {
    pub iteration: u32,
    pub task_list_revision: Option<u64>,
    pub outcome: TaskListStopOutcome,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskListStopOutcome {
    Incomplete,
    Complete,
    Unavailable,
    TimedOut,
    TooManyItems,
}

impl TaskListStopOutcome {
    pub(super) fn failure(self) -> Option<&'static str> {
        match self {
            Self::Incomplete | Self::Complete => None,
            Self::Unavailable => Some("the committed Task list is unavailable"),
            Self::TimedOut => Some("reading the committed Task list timed out"),
            Self::TooManyItems => Some("the Task list exceeds the stop condition's item limit"),
        }
    }
}

pub(super) async fn observe(
    session: &Session,
    storage: &dyn Storage,
    iteration: u32,
) -> TaskListStopObservation {
    use TaskListStopOutcome::{TimedOut, Unavailable};

    let (task_list_revision, outcome) = match tokio::time::timeout(
        TASK_READ_TIMEOUT,
        storage.load_task_control_plane(&session.id),
    )
    .await
    {
        Ok(Ok(Some(current)))
            if current.id == session.id
                && current.created_at == session.created_at
                && session.check_conversation_generation(&current).is_ok() =>
        {
            check_task_list(&current)
        }
        Ok(_) => (None, Unavailable),
        Err(_) => (None, TimedOut),
    };
    TaskListStopObservation {
        iteration,
        task_list_revision,
        outcome,
    }
}

fn check_task_list(session: &Session) -> (Option<u64>, TaskListStopOutcome) {
    use TaskListStopOutcome::{Complete, Incomplete, TooManyItems, Unavailable};

    let revision = session
        .task_list_version_meta()
        .or_else(|| session.todo_list_version_meta())
        .map(|version| version.parse())
        .transpose();
    let Ok(revision) = revision else {
        return (None, Unavailable);
    };
    let Some(tasks) = session.task_list.as_ref() else {
        return (revision, Incomplete);
    };
    let outcome = if tasks.session_id != session.id {
        Unavailable
    } else if tasks.items.len() > MAX_TASK_ITEMS {
        TooManyItems
    } else if !tasks.items.is_empty()
        && tasks
            .items
            .iter()
            .all(|item| item.status == TaskItemStatus::Completed)
    {
        Complete
    } else {
        Incomplete
    };
    (revision, outcome)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::config::AgentLoopConfig;
    use crate::runtime::counted_loop::{
        before_round, begin, finish, read_loop_state, terminal, CountedLoopConfig, LoopState,
        LoopStatus, TerminalDecision,
    };
    use bamboo_agent_core::AgentError;
    use bamboo_domain::{RuntimeSessionPersistence, TaskItem, TaskList};
    use bamboo_storage::{LockedSessionStore, SessionStoreV2};
    use std::{io, sync::Arc};
    use tokio::sync::Notify;
    use tokio_util::sync::CancellationToken;

    struct TaskRead {
        pending: bool,
        started: Notify,
    }

    #[async_trait::async_trait]
    impl Storage for TaskRead {
        async fn load_task_control_plane(&self, _: &str) -> io::Result<Option<Session>> {
            self.started.notify_one();
            if self.pending {
                std::future::pending().await
            } else {
                Err(io::Error::other("synthetic unavailable Task view"))
            }
        }

        async fn save_session(&self, _: &Session) -> io::Result<()> {
            panic!("the predicate only reads the Task view")
        }

        async fn load_session(&self, _: &str) -> io::Result<Option<Session>> {
            panic!("the predicate uses the Task control-plane read")
        }

        async fn delete_session(&self, _: &str) -> io::Result<bool> {
            panic!("the predicate only reads the Task view")
        }
    }

    struct Boundary {
        session: Session,
        config: AgentLoopConfig,
        store: Arc<SessionStoreV2>,
        task_read: Arc<TaskRead>,
        generation: String,
        _home: tempfile::TempDir,
    }

    impl Boundary {
        async fn new(pending: bool) -> Self {
            let home = tempfile::tempdir().unwrap();
            let mut session = Session::new("task-condition", "fixture");
            let store = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
            store.save_session(&session).await.unwrap();
            let task_read = Arc::new(TaskRead {
                pending,
                started: Notify::new(),
            });
            let config = AgentLoopConfig {
                counted_loop: Some(CountedLoopConfig::new(3, 4).until_task_list_complete()),
                storage: Some(task_read.clone()),
                persistence: Some(Arc::new(LockedSessionStore::new(store.clone()))),
                ..AgentLoopConfig::default()
            };
            let generation = begin(&mut session, &config, "execution", "Check the plan")
                .await
                .unwrap()
                .unwrap();
            assert!(before_round(&mut session, &config, "execution")
                .await
                .unwrap());
            Self {
                session,
                config,
                store,
                task_read,
                generation,
                _home: home,
            }
        }

        async fn durable_loop(&self) -> LoopState {
            let durable = self
                .store
                .load_session(&self.session.id)
                .await
                .unwrap()
                .unwrap();
            read_loop_state(&durable).unwrap().unwrap()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn unavailable_or_timed_out_task_view_records_failure_in_the_same_generation() {
        for (pending, outcome) in [
            (false, TaskListStopOutcome::Unavailable),
            (true, TaskListStopOutcome::TimedOut),
        ] {
            let mut fixture = Boundary::new(pending).await;
            let error = terminal(
                &mut fixture.session,
                &fixture.config,
                &CancellationToken::new(),
            )
            .await;
            assert!(matches!(error, Err(AgentError::Tool(_))));
            let durable = fixture.durable_loop().await;
            assert_eq!(durable.schema_version, 3);
            assert_eq!(durable.generation, fixture.generation);
            assert_eq!(durable.status, LoopStatus::Failed);
            assert_eq!((durable.iterations_started, durable.rounds_started), (1, 1));
            assert_eq!(
                durable.task_list_stop.unwrap().last_observation.unwrap(),
                TaskListStopObservation {
                    iteration: 1,
                    task_list_revision: None,
                    outcome,
                }
            );
            assert!(
                !before_round(&mut fixture.session, &fixture.config, "execution")
                    .await
                    .unwrap()
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cancel_and_explicit_stop_interrupt_a_pending_task_view() {
        for cancel_execution in [true, false] {
            let mut fixture = Boundary::new(true).await;
            let cancellation = CancellationToken::new();
            let counted = fixture.config.counted_loop.as_ref().unwrap();
            let signal = async {
                fixture.task_read.started.notified().await;
                if cancel_execution {
                    cancellation.cancel();
                } else {
                    counted.stop();
                }
            };
            let (result, ()) = tokio::join!(
                terminal(&mut fixture.session, &fixture.config, &cancellation),
                signal
            );
            let expected = if cancel_execution {
                assert!(matches!(result, Err(AgentError::Cancelled)));
                finish(
                    &mut fixture.session,
                    &fixture.config,
                    Some(&fixture.generation),
                    &Err(AgentError::Cancelled),
                )
                .await
                .unwrap();
                LoopStatus::Cancelled
            } else {
                assert!(matches!(result, Ok(TerminalDecision::Stop)));
                LoopStatus::Stopped
            };
            let durable = fixture.durable_loop().await;
            assert_eq!(durable.status, expected);
            assert_eq!((durable.iterations_started, durable.rounds_started), (1, 1));
            assert!(durable.task_list_stop.unwrap().last_observation.is_none());
        }
    }

    struct CancelAtFailureCheckpoint {
        persistence: LockedSessionStore,
        cancel: CancellationToken,
    }

    #[async_trait::async_trait]
    impl RuntimeSessionPersistence for CancelAtFailureCheckpoint {
        async fn save_runtime_session(&self, session: &mut Session) -> io::Result<()> {
            self.persistence.save_runtime_session(session).await
        }

        async fn checkpoint_runtime_session(&self, session: &mut Session) -> io::Result<()> {
            self.persistence.checkpoint_runtime_session(session).await?;
            if read_loop_state(session).unwrap().unwrap().status == LoopStatus::Failed {
                self.cancel.cancel();
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn cancellation_during_the_failure_checkpoint_controls_the_terminal_result() {
        let mut fixture = Boundary::new(false).await;
        let cancel = CancellationToken::new();
        fixture.config.persistence = Some(Arc::new(CancelAtFailureCheckpoint {
            persistence: LockedSessionStore::new(fixture.store.clone()),
            cancel: cancel.clone(),
        }));
        let result = terminal(&mut fixture.session, &fixture.config, &cancel).await;
        assert!(matches!(result, Err(AgentError::Cancelled)));
        assert_eq!(fixture.durable_loop().await.status, LoopStatus::Failed);

        finish(
            &mut fixture.session,
            &fixture.config,
            Some(&fixture.generation),
            &Err(AgentError::Cancelled),
        )
        .await
        .unwrap();
        let durable = fixture.durable_loop().await;
        assert_eq!(durable.status, LoopStatus::Cancelled);
        assert_eq!(
            durable
                .task_list_stop
                .unwrap()
                .last_observation
                .unwrap()
                .outcome,
            TaskListStopOutcome::Unavailable
        );
    }

    #[test]
    fn empty_oversized_and_foreign_task_lists_do_not_satisfy_the_condition() {
        let mut session = Session::new("task-condition", "fixture");
        let mut tasks = TaskList {
            session_id: session.id.clone(),
            title: "Task list".into(),
            items: Vec::new(),
            created_at: session.created_at,
            updated_at: session.created_at,
        };
        session.set_task_list(tasks.clone());
        assert_eq!(check_task_list(&session).1, TaskListStopOutcome::Incomplete);
        tasks.items.resize(
            MAX_TASK_ITEMS + 1,
            TaskItem {
                status: TaskItemStatus::Completed,
                ..TaskItem::default()
            },
        );
        session.set_task_list(tasks.clone());
        assert_eq!(
            check_task_list(&session).1,
            TaskListStopOutcome::TooManyItems
        );
        tasks.items.truncate(1);
        tasks.session_id = "different-session".into();
        session.set_task_list(tasks);
        assert_eq!(
            check_task_list(&session).1,
            TaskListStopOutcome::Unavailable
        );
    }
}
