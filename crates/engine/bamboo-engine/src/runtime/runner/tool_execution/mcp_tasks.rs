//! Transfer an admitted MCP task only after the paired running receipt is in
//! the originating Root checkpoint.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use bamboo_agent_core::tools::ToolResultFuture;
use bamboo_agent_core::{AgentError, Session};
use bamboo_domain::{Message, Role, SessionConversationFence, SessionKind, SessionMessageId};
use parking_lot::Mutex;
use tokio::sync::OwnedSemaphorePermit;
use tokio_util::sync::CancellationToken;

use crate::runtime::config::AgentLoopConfig;
use crate::session_messaging::mcp_tasks::McpTaskOwner;
use crate::SessionMessenger;

tokio::task_local! {
    pub(in crate::runtime::runner) static MCP_TASK_ROUND: Arc<McpTaskRound>;
}

pub(in crate::runtime::runner) struct McpTaskRound {
    owner: McpTaskOwner,
    messenger: Arc<SessionMessenger>,
    assistant_message_id: String,
    pending: Mutex<Option<PendingTask>>,
    checkpointing: AtomicBool,
    cancel: CancellationToken,
}

struct PendingTask {
    call_id: String,
    handle: SessionMessageId,
    acknowledgement: String,
    completion: ToolResultFuture,
    permit: OwnedSemaphorePermit,
}

impl McpTaskRound {
    pub(in crate::runtime::runner) fn for_root(
        session: &Session,
        config: &AgentLoopConfig,
        cancel: &CancellationToken,
    ) -> Option<Arc<Self>> {
        if session.kind != SessionKind::Root
            || !session.authority_identity.is_ordinary()
            || config.effective_counted_loop().is_some()
            || config.run_deadline.is_some()
        {
            return None;
        }
        let writer = config.persistence.as_ref()?.root_actor_writer()?;
        if writer.fence.actor_id.as_str() != session.id || writer.created_at != session.created_at {
            return None;
        }
        Some(Arc::new(Self {
            owner: McpTaskOwner {
                session_id: session.id.clone(),
                conversation: SessionConversationFence::capture(session).ok()?,
                run_id: writer.fence.run_id,
            },
            messenger: config.mcp_task_messenger.clone()?,
            assistant_message_id: session.messages.last()?.id.clone(),
            pending: Mutex::new(None),
            checkpointing: AtomicBool::new(false),
            cancel: cancel.clone(),
        }))
    }

    async fn checkpoint(
        &self,
        session: &mut Session,
        config: &AgentLoopConfig,
        call_id: &str,
        acknowledgement: &str,
    ) -> Result<bool, AgentError> {
        let Some(task) = self
            .pending
            .lock()
            .take_if(|task| task.call_id == call_id && task.acknowledgement == acknowledgement)
        else {
            return Ok(false);
        };
        if !session.messages.iter().any(|message| {
            message.id == self.assistant_message_id
                && message.role == Role::Assistant
                && message
                    .tool_calls
                    .iter()
                    .flatten()
                    .any(|call| call.id == call_id)
        }) {
            return Err(AgentError::Tool(
                "MCP task was accepted but its paired running receipt was lost".into(),
            ));
        }
        let persistence = config.persistence.as_ref().ok_or_else(|| {
            AgentError::Tool("Host persistence missing for MCP running receipt".into())
        })?;
        let mut candidate = session.clone();
        let receipt = Message::tool_result(call_id, acknowledgement);
        candidate.add_message(receipt.clone());
        let mut completion_cancel = self.cancel.clone();
        self.checkpointing.store(true, Ordering::Relaxed);
        let checkpoint_error = match persistence.save_runtime_session(&mut candidate).await {
            Ok(()) => None,
            Err(error) => {
                let error = AgentError::Tool(format!(
                    "MCP running receipt could not be persisted: {error}"
                ));
                // Storage can lose the writer after replacing Main. Only a
                // read of the original immutable pair authorizes settlement.
                let Some(observed) = self
                    .messenger
                    .observed_mcp_running_receipt(&self.owner, &receipt)
                    .await
                else {
                    self.checkpointing.store(false, Ordering::Relaxed);
                    return Err(error);
                };
                candidate = observed;
                completion_cancel = self.cancel.child_token();
                completion_cancel.cancel();
                Some(error)
            }
        };
        *session = candidate;
        self.messenger.spawn_mcp_task_completion(
            self.owner.clone(),
            task.handle,
            task.call_id,
            task.completion,
            &completion_cancel,
            task.permit,
        );
        self.checkpointing.store(false, Ordering::Relaxed);
        if let Some(error) = checkpoint_error {
            return Err(error);
        }
        if self.cancel.is_cancelled() {
            return Err(AgentError::Cancelled);
        }
        Ok(true)
    }
}

pub(in crate::runtime::runner) async fn dispatch_tool_round<T>(
    round: Option<Arc<McpTaskRound>>,
    cancel: &CancellationToken,
    dispatch: impl Future<Output = Result<T, AgentError>>,
) -> Result<T, AgentError> {
    let dispatch = async {
        if let Some(round) = &round {
            MCP_TASK_ROUND.scope(round.clone(), dispatch).await
        } else {
            dispatch.await
        }
    };
    tokio::pin!(dispatch);
    tokio::select! {
        biased;
        _ = cancel.cancelled() => {
            // An in-flight durable pair must either register its completion
            // or fail before this run releases the writer.
            if round.as_ref().is_some_and(|round| round.checkpointing.load(Ordering::Relaxed)) {
                dispatch.await?;
            }
            Err(AgentError::Cancelled)
        },
        result = &mut dispatch => result,
    }
}

pub(super) async fn checkpoint_running_receipt(
    session: &mut Session,
    config: &AgentLoopConfig,
    call_id: &str,
    acknowledgement: &str,
) -> Result<bool, AgentError> {
    let Ok(round) = MCP_TASK_ROUND.try_with(Arc::clone) else {
        return Ok(false);
    };
    round
        .checkpoint(session, config, call_id, acknowledgement)
        .await
}

pub(super) fn reserve_mcp_task() -> Option<OwnedSemaphorePermit> {
    MCP_TASK_ROUND
        .try_with(|round| round.messenger.reserve_mcp_task())
        .ok()
        .flatten()
}

pub(super) fn stage_mcp_task(
    call_id: String,
    handle: SessionMessageId,
    acknowledgement: String,
    completion: ToolResultFuture,
    permit: OwnedSemaphorePermit,
) -> bool {
    MCP_TASK_ROUND
        .try_with(|round| {
            let mut pending = round.pending.lock();
            if pending.is_some() {
                return false;
            }
            *pending = Some(PendingTask {
                call_id,
                handle,
                acknowledgement,
                completion,
                permit,
            });
            true
        })
        .unwrap_or(false)
}

pub(super) fn is_mcp_running_receipt(call_id: &str, result: &str) -> bool {
    MCP_TASK_ROUND
        .try_with(|round| {
            round
                .pending
                .lock()
                .as_ref()
                .is_some_and(|task| task.call_id == call_id && task.acknowledgement == result)
        })
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_agent_core::tools::{ToolCall, ToolResult};
    use bamboo_domain::{
        FunctionCall, RuntimeSessionPersistence, SessionInboxLimits, SessionInboxPort,
        SessionMessageEnvelope, Storage,
    };
    use bamboo_storage::{FileSessionInbox, SessionStoreV2};
    use std::{io, time::Duration};
    use tokio::sync::Notify;

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum CheckpointCase {
        Stop,
        HostShutdown,
        FailureBeforeReplace,
        FailureAfterReplace,
    }

    struct PausedCheckpoint {
        storage: Arc<SessionStoreV2>,
        entered: Notify,
        release: Notify,
        case: CheckpointCase,
    }

    #[async_trait::async_trait]
    impl RuntimeSessionPersistence for PausedCheckpoint {
        async fn load_runtime_session(&self, id: &str) -> io::Result<Option<Session>> {
            self.storage.load_session(id).await
        }

        async fn save_runtime_session(&self, session: &mut Session) -> io::Result<()> {
            self.entered.notify_one();
            self.release.notified().await;
            if self.case == CheckpointCase::FailureBeforeReplace {
                return Err(io::Error::other("failure before replacing Main"));
            }
            self.storage.save_session(session).await?;
            if self.case == CheckpointCase::FailureAfterReplace {
                return Err(io::Error::other("failure after replacing Main"));
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn mcp_task_cancel_during_checkpoint_retains_the_result_until_the_inbox_has_space() {
        check_checkpoint_case(CheckpointCase::Stop).await;
    }

    #[tokio::test]
    async fn mcp_task_checkpoint_failure_settles_only_a_published_receipt() {
        check_checkpoint_case(CheckpointCase::FailureBeforeReplace).await;
        check_checkpoint_case(CheckpointCase::FailureAfterReplace).await;
    }

    #[tokio::test]
    async fn mcp_task_host_shutdown_releases_an_output_waiting_for_inbox_space() {
        check_checkpoint_case(CheckpointCase::HostShutdown).await;
    }

    async fn check_checkpoint_case(case: CheckpointCase) {
        const TARGET: &str = "mcp-checkpoint-cancel";
        const CALL: &str = "same-wire-call";
        let home = tempfile::TempDir::new().unwrap();
        let storage = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
        let mut session = Session::new(TARGET, "test-model");
        session.add_message(Message::assistant_with_reasoning(
            String::new(),
            Some(vec![ToolCall {
                id: CALL.into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "mcp__test__lookup".into(),
                    arguments: "{}".into(),
                },
            }]),
            None,
        ));
        storage.save_session(&session).await.unwrap();
        let inbox = Arc::new(FileSessionInbox::new(
            storage.clone(),
            SessionInboxLimits {
                max_backlog: 1,
                ..SessionInboxLimits::default()
            },
        ));
        let mut filler = SessionMessageEnvelope::user_input(TARGET, "Queued guidance");
        filler.correlation_id = Some("session-guidance".into());
        inbox.deliver(&filler).await.unwrap();
        let shutdown = CancellationToken::new();
        let messenger = Arc::new(
            SessionMessenger::new(
                storage.clone(),
                inbox.clone(),
                crate::SessionActivationRouter::new(),
            )
            .with_mcp_task_host_shutdown(shutdown.clone()),
        );
        let cancel = CancellationToken::new();
        let handle = SessionMessageId::new();
        let acknowledgement = serde_json::json!({"status":"running","handle":handle}).to_string();
        let round = Arc::new(McpTaskRound {
            owner: McpTaskOwner {
                session_id: TARGET.into(),
                conversation: SessionConversationFence::capture(&session).unwrap(),
                run_id: "original-run".into(),
            },
            assistant_message_id: session.messages.last().unwrap().id.clone(),
            pending: Mutex::new(Some(PendingTask {
                call_id: CALL.into(),
                handle,
                acknowledgement: acknowledgement.clone(),
                completion: Box::pin(async move {
                    assert!(
                        case == CheckpointCase::HostShutdown,
                        "a cancelled task must stop polling"
                    );
                    ToolResult::text(true, "remote completed")
                }),
                permit: messenger.reserve_mcp_task().unwrap(),
            })),
            messenger: messenger.clone(),
            checkpointing: AtomicBool::new(false),
            cancel: cancel.clone(),
        });
        let persistence = Arc::new(PausedCheckpoint {
            storage: storage.clone(),
            entered: Notify::new(),
            release: Notify::new(),
            case,
        });
        let config = AgentLoopConfig {
            persistence: Some(persistence.clone()),
            ..Default::default()
        };
        let stop = cancel.clone();
        let expected_ack = acknowledgement.clone();
        let runner = tokio::spawn(async move {
            dispatch_tool_round(Some(round), &stop, async {
                checkpoint_running_receipt(&mut session, &config, CALL, &acknowledgement).await
            })
            .await
        });
        tokio::time::timeout(Duration::from_secs(5), persistence.entered.notified())
            .await
            .expect("running receipt reached its durable checkpoint");
        if case == CheckpointCase::Stop {
            cancel.cancel();
        }
        persistence.release.notify_one();
        let result = runner.await.unwrap();
        match case {
            CheckpointCase::Stop => assert!(matches!(result, Err(AgentError::Cancelled))),
            CheckpointCase::HostShutdown => assert!(matches!(result, Ok(true))),
            _ => assert!(matches!(result, Err(AgentError::Tool(_)))),
        }

        let canonical = storage.load_session(TARGET).await.unwrap().unwrap();
        let pair = canonical.messages.last().unwrap();
        if case == CheckpointCase::FailureBeforeReplace {
            assert_eq!(pair.role, Role::Assistant);
        } else {
            assert_eq!(pair.role, Role::Tool);
            assert_eq!(pair.tool_call_id.as_deref(), Some(CALL));
            assert_eq!(pair.content, expected_ack);
            // Remain full through several attempts, then release the same queue.
            tokio::time::sleep(Duration::from_millis(1_300)).await;
        }

        if case == CheckpointCase::HostShutdown {
            shutdown.cancel();
        }
        let should_deliver = matches!(
            case,
            CheckpointCase::Stop | CheckpointCase::FailureAfterReplace
        );
        if !should_deliver {
            tokio::time::timeout(Duration::from_secs(5), async {
                while Arc::strong_count(&messenger) != 1 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("no Host task retains the original Messenger");
        }
        assert!(inbox.cancel_guidance(TARGET, &filler.id).await.unwrap());
        if !should_deliver {
            assert_eq!(inbox.inspect(TARGET).await.unwrap().pending, 0);
            return;
        }
        tokio::time::timeout(Duration::from_secs(6), async {
            loop {
                let backlog = inbox.inspect(TARGET).await.unwrap();
                if backlog.pending == 1 {
                    assert!(!backlog.activation_pending());
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the original task remained owned through Inbox backpressure");
    }
}
