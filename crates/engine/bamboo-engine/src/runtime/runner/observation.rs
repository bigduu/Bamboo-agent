//! One execution-local permission to combine a native observation with
//! its results. Never inferred from a previous run or a scheduling hint.
use crate::runtime::stream::handler::StreamHandlingOutput;
use bamboo_agent_core::tools::{ToolExecutionSessionFlags, ToolExecutor};
use bamboo_agent_core::{AgentError, Role, Session};
use bamboo_domain::{AgentHookPoint, SessionCallerReference, ToolCall};
use bamboo_llm::{LLMChunk, LLMStream};
use futures::StreamExt;
use std::sync::Arc;

use tokio_util::task::AbortOnDropHandle;

type UsageWrite = Result<Option<AbortOnDropHandle<()>>, AgentError>;

/// One authoritative receipt at a time. After it succeeds, only the optional
/// diagnostic append can overlap round finalization and the next prelude.
/// All exits join that append. Dropping the runner aborts both tasks.
#[derive(Default)]
pub(crate) struct ObservationReceipt {
    writer: std::sync::OnceLock<AbortOnDropHandle<UsageWrite>>,
    diagnostic: Option<AbortOnDropHandle<()>>,
}

impl ObservationReceipt {
    pub(super) fn start(
        &self,
        write: impl std::future::Future<Output = Result<(), AgentError>> + Send + 'static,
        diagnostic: Option<impl std::future::Future<Output = ()> + Send + 'static>,
    ) -> Result<(), AgentError> {
        if self.writer.get().is_some() || self.diagnostic.is_some() {
            return Err(AgentError::LLMNonRetryable(
                "duplicate observation receipt".into(),
            ));
        }
        self.writer
            .set(AbortOnDropHandle::new(tokio::spawn(async move {
                write.await?;
                Ok(diagnostic.map(|log| AbortOnDropHandle::new(tokio::spawn(log))))
            })))
            .map_err(|_| AgentError::LLMNonRetryable("duplicate observation receipt".into()))
    }

    pub(super) async fn settle(&mut self) -> Result<(), AgentError> {
        let Some(task) = self.writer.take() else {
            return Ok(());
        };
        let started = std::time::Instant::now();
        let result = task.await.map_err(|error| {
            AgentError::LLMNonRetryable(format!("observation usage writer failed: {error}"))
        })?;
        tracing::debug!(target:"bamboo.session_persistence", phase="observation_usage_join",
            wait_us=started.elapsed().as_micros() as u64, success=result.is_ok(),
            "Settled read-only model usage");
        self.diagnostic = result?;
        Ok(())
    }

    pub(super) async fn drain_diagnostic(&mut self) {
        let Some(task) = self.diagnostic.take() else {
            return;
        };
        let started = std::time::Instant::now();
        if let Err(error) = task.await {
            tracing::warn!(%error, "Read-only token log writer failed");
        }
        tracing::debug!(target:"bamboo.session_persistence", phase="observation_log_join",
            wait_us=started.elapsed().as_micros() as u64, "Drained read-only token log");
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Observation {
    start: usize,
    count: usize,
}

impl Observation {
    // Cheap screening only. This never authorizes a deferred intent.
    pub(super) fn candidate(
        config: &crate::runtime::config::AgentLoopConfig,
        session: &Session,
        output: &StreamHandlingOutput,
    ) -> bool {
        Self::ordinary_read(config, session)
            && output.provider_transcript_items.is_empty()
            && !output.tool_calls.is_empty()
            && output.tool_calls.iter().all(|call| {
                matches!(call.function.name.as_str(), "Read" | "Glob")
                    && session.allows_model_tool_execution(&call.function.name)
            })
    }

    pub(super) fn ordinary_read(
        config: &crate::runtime::config::AgentLoopConfig,
        session: &Session,
    ) -> bool {
        let flags = ToolExecutionSessionFlags::from_session_and_configured_mode(
            session,
            config.permission_mode.unwrap_or_default(),
        );
        config.persistence.is_some()
            && SessionCallerReference::from(session).is_ordinary_root()
            && !flags.plan_read_only
            && (flags.auto_approve_permissions || flags.bypass_permissions)
    }

    /// Scheduling hints are insufficient for durability. Only framework-owned
    /// local observations can run without a durable intent. One opaque sibling,
    /// hook or approval keeps the entire request on the ordinary write path.
    pub(super) fn eligible(
        config: &crate::runtime::config::AgentLoopConfig,
        tools: &Arc<dyn ToolExecutor>,
        session: &Session,
        output: &StreamHandlingOutput,
    ) -> bool {
        Self::candidate(config, session, output)
            && Self::private_access(config, session)
            && native_observations(tools, &output.tool_calls)
    }

    pub(super) fn private_access(
        config: &crate::runtime::config::AgentLoopConfig,
        session: &Session,
    ) -> bool {
        config
            .persistence
            .as_ref()
            .and_then(|p| p.root_actor_writer())
            .is_some_and(|owner| {
                owner.fence.actor_id == session.id && owner.created_at == session.created_at
            })
            && !crate::runtime::loop_control::suspension::active(config)
            && !config.goal_loop_active()
            && config.ticket_worker_plan.is_none()
            && !crate::ticket_runtime::is_managed_work_root(session)
            && ![
                AgentHookPoint::BeforeToolExecution,
                AgentHookPoint::AfterToolExecution,
            ]
            .into_iter()
            .any(|point| config.hook_runner.has_hooks_for(point))
    }

    /// Mint the in-memory suffix only at dispatch, after live authority
    /// refresh. The statistics decision must never produce this token.
    pub(super) fn admit(
        config: &crate::runtime::config::AgentLoopConfig,
        tools: &Arc<dyn ToolExecutor>,
        session: &Session,
        output: &StreamHandlingOutput,
    ) -> Option<Self> {
        Self::eligible(config, tools, session, output).then_some(Self {
            start: session.messages.len(),
            count: output.tool_calls.len(),
        })
    }

    /// Cancellation and handoff must agree on which ordered suffix belongs
    /// to this dispatch. Unknown or intervening input is never truncated.
    fn suffix(self, session: &Session) -> Option<(&[ToolCall], &[bamboo_domain::Message])> {
        let (assistant, results) = session.messages.get(self.start..)?.split_first()?;
        let calls = assistant.tool_calls.as_deref()?;
        (assistant.role == Role::Assistant
            && self.count == calls.len()
            && results.len() <= calls.len()
            && calls
                .iter()
                .all(|c| matches!(c.function.name.as_str(), "Read" | "Glob"))
            && calls.iter().zip(results).all(|(call, result)| {
                result.role == Role::Tool
                    && result.tool_call_id.as_deref() == Some(call.id.as_str())
            }))
        .then_some((calls, results))
    }

    pub(super) fn complete(self, session: &Session) -> bool {
        self.suffix(session).is_some_and(|(_, results)| {
            results.len() == self.count && results.iter().all(|r| r.tool_success == Some(true))
        })
    }

    pub(super) fn discard_incomplete(self, session: &mut Session, sent: &[ToolCall]) {
        if self
            .suffix(session)
            .is_some_and(|(calls, results)| calls == sent && results.len() < self.count)
        {
            session.messages.truncate(self.start);
        }
    }
}

fn native_observations(tools: &Arc<dyn ToolExecutor>, calls: &[bamboo_domain::ToolCall]) -> bool {
    !calls.is_empty()
        && calls.iter().all(|call| {
            let name = call.function.name.as_str();
            matches!(name, "Read" | "Glob")
                && tools
                    .exact_tool_owner(name)
                    .is_some_and(|owner| owner.local_tool_is_native_builtin(name))
                && bamboo_tools::parallel::ToolCallRuntime::supports_parallel(tools, call)
                && crate::runtime::runner::tool_execution::streamed_arguments_are_executable(
                    &call.function.arguments,
                )
        })
}

type Response = bamboo_llm::provider::Result<LLMStream>;

/// Bound the unconfirmed transport. The accepted consumer still owns every
/// original frame (including retry, timeout, accounting and error semantics).
/// Only the request's existing private native Read plan can see calls early.
const PRIVATE_FRAMES: usize = 8;

pub(super) async fn prepare_response(
    stream: &mut (impl futures::Stream<Item = bamboo_llm::provider::Result<LLMChunk>> + Unpin),
    frames: &mut Vec<bamboo_llm::provider::Result<LLMChunk>>,
    mut reads: Option<&mut super::streamed_reads::StreamReads<'_>>,
) {
    let mut changed = false;
    while frames.len() < PRIVATE_FRAMES {
        // Drain immediately ready frames first. In particular an error or a
        // mixed batch already buffered must not trigger a fresh file read.
        let next = tokio::select! {
            biased;
            frame = stream.next() => frame,
            _ = async {
                if let Some(plan) = reads.as_deref_mut() {
                    if std::mem::take(&mut changed) {
                        plan.offer_prefix(frames);
                    }
                    plan.drive().await;
                }
                std::future::pending::<()>().await
            } => unreachable!(),
        };
        let Some(frame) = next else { break };
        changed |= matches!(
            &frame,
            Ok(LLMChunk::ToolCalls(_) | LLMChunk::ToolCallsIndexed(_))
        );
        let terminal = matches!(&frame, Ok(LLMChunk::Done));
        let failed = frame.is_err();
        frames.push(frame);
        if failed {
            return;
        }
        if terminal {
            break;
        }
    }
    // Done, EOF or backpressure ends transport work, not the private window.
    // Confirmation always wins over a pending disk read.
    if let Some(plan) = reads {
        if changed {
            plan.offer_prefix(frames);
        }
        plan.drive().await;
    }
}

/// Keep the same request pinned for live retry if the writer finishes first.
/// Confirmation gates publication and admission, not private preparation.
pub(super) async fn receive_while_committing(
    mut request: std::pin::Pin<
        &mut impl std::future::Future<Output = Result<Response, AgentError>>,
    >,
    confirmation: impl std::future::Future<Output = Result<(), AgentError>>,
    cancel: &tokio_util::sync::CancellationToken,
    reads: Option<&mut super::streamed_reads::StreamReads<'_>>,
) -> Result<Option<Response>, AgentError> {
    tokio::pin!(confirmation);
    let response = tokio::select! {
        biased;
        saved = &mut confirmation => return saved.map(|()| None),
        response = &mut request => response,
    };
    let Ok(Ok(stream)) = response else {
        confirmation.await?;
        return response.map(Some);
    };
    let mut stream = stream.fuse();
    let mut prefix = Vec::new();
    tokio::select! {
        biased;
        saved = &mut confirmation => saved?,
        _ = cancel.cancelled() => confirmation.await?,
        _ = prepare_response(&mut stream, &mut prefix, reads) => confirmation.await?,
    }
    tracing::debug!(target:"bamboo.session_persistence", phase="observation_prefetch",
        frames=prefix.len(), "Private frames released after writer confirmation");
    Ok(Some(Ok(Box::pin(
        futures::stream::iter(prefix).chain(stream),
    ))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_agent_core::{tools::FunctionCall, Message};

    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn observation_receipt_separates_commit_from_ordered_diagnostic() {
        let mut receipt = ObservationReceipt::default();
        let (release, blocked) = tokio::sync::oneshot::channel();
        let (done, finished) = tokio::sync::oneshot::channel();
        receipt
            .start(
                async { Ok(()) },
                Some(async move {
                    blocked.await.unwrap();
                    done.send(()).unwrap();
                }),
            )
            .unwrap();
        receipt.settle().await.unwrap();
        receipt.settle().await.unwrap();
        assert!(receipt.start(async { Ok(()) }, Some(async {})).is_err());
        let drain = receipt.drain_diagnostic();
        tokio::pin!(drain);
        assert!(futures::poll!(&mut drain).is_pending());
        release.send(()).unwrap();
        drain.await;
        finished.await.unwrap();
    }

    #[tokio::test]
    async fn observation_receipt_failure_never_starts_diagnostic() {
        let mut receipt = ObservationReceipt::default();
        let (ran, check) = tokio::sync::oneshot::channel();
        receipt
            .start(
                async { Err(AgentError::Cancelled) },
                Some(async move {
                    ran.send(()).unwrap();
                }),
            )
            .unwrap();
        assert!(matches!(receipt.settle().await, Err(AgentError::Cancelled)));
        receipt.drain_diagnostic().await;
        assert!(check.await.is_err());
    }

    struct Unowned;
    #[async_trait::async_trait]
    impl ToolExecutor for Unowned {
        async fn execute(
            &self,
            _: &ToolCall,
        ) -> Result<bamboo_agent_core::tools::ToolResult, bamboo_agent_core::tools::ToolError>
        {
            unreachable!("admission cannot dispatch")
        }
        fn list_tools(&self) -> Vec<bamboo_agent_core::tools::ToolSchema> {
            vec![]
        }
        fn call_concurrency_safe(&self, _: &ToolCall) -> bool {
            true
        }
    }

    #[test]
    fn observation_admission_requires_exact_native_calls_and_every_sibling() {
        let native: Arc<dyn ToolExecutor> = Arc::new(bamboo_tools::BuiltinToolExecutor::new());
        let shadow: Arc<dyn ToolExecutor> = Arc::new(Unowned);
        let mut read = single_read_call();
        read.function.arguments = r#"{"file_path":"/tmp/example"}"#.into();
        let mut glob = read.clone();
        glob.function.name = "Glob".into();
        glob.function.arguments = r#"{"pattern":"*.rs"}"#.into();
        assert!(super::native_observations(&native, &[read.clone(), glob]));
        assert!(!super::native_observations(&native, &[]));
        assert!(!super::native_observations(
            &shadow,
            std::slice::from_ref(&read)
        ));
        for name in [
            "read_file",
            "Write",
            "Edit",
            "exec_command",
            "write_stdin",
            "load_skill",
            "Task",
            "session_control",
            "mcp__remote__Read",
            "WebFetch",
        ] {
            let mut sibling = read.clone();
            sibling.function.name = name.into();
            assert!(
                !super::native_observations(&native, &[read.clone(), sibling]),
                "{name}"
            );
        }
        read.function.arguments = "{".into();
        assert!(!super::native_observations(&native, &[read]));
    }

    #[test]
    fn observation_admission_cancellation_discards_only_an_incomplete_local_tail() {
        let mut calls = vec![single_read_call(), single_read_call()];
        calls[1].id = "second".into();
        let observation = Observation { start: 1, count: 2 };
        for count in 0..=2 {
            let mut session = Session::new("cancel", "model");
            session.add_message(Message::user("read"));
            session.add_message(Message::assistant("", Some(calls.clone())));
            for call in calls.iter().take(count) {
                session.add_message(Message::tool_result(&call.id, "ok"));
            }
            let mut with_input = session.clone();
            with_input.add_message(Message::user("new input"));
            observation.discard_incomplete(&mut with_input, &calls);
            assert_eq!(with_input.messages.len(), count + 3);
            observation.discard_incomplete(&mut session, &calls);
            assert_eq!(session.messages.len(), if count == 2 { 4 } else { 1 });
        }
    }

    fn single_read_call() -> ToolCall {
        ToolCall {
            id: "call-read".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "Read".to_string(),
                arguments: "{}".to_string(),
            },
        }
    }

    #[test]
    fn observation_handoff_only_accepts_an_exact_complete_tail() {
        let mut session = Session::new("paired-observation", "model");
        session.add_message(Message::user("inspect"));
        let calls: Vec<_> = ["a", "b"]
            .iter()
            .map(|id| ToolCall {
                id: id.to_string(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "Read".into(),
                    arguments: "{}".into(),
                },
            })
            .collect();
        session.add_message(Message::assistant("", Some(calls)));
        let observation = Observation { start: 1, count: 2 };
        for id in ["a", "b"] {
            assert!(!observation.complete(&session));
            let mut message = Message::tool_result(id, "ok");
            message.tool_success = Some(true);
            session.add_message(message);
        }
        assert!(observation.complete(&session));
        assert!(!(Observation { start: 0, count: 2 }).complete(&session));
        session.messages.swap(2, 3);
        assert!(!observation.complete(&session));
        session.messages.swap(2, 3);
        session.messages[2].tool_success = Some(false);
        assert!(!observation.complete(&session));
        session.messages[2].tool_success = Some(true);
        session.add_message(Message::user("new input"));
        assert!(!observation.complete(&session));
    }

    #[tokio::test]
    async fn observation_handoff_bounds_private_receipt_and_replays_in_order() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        for fail in [false, true] {
            let seen = Arc::new(AtomicUsize::new(0));
            let count = seen.clone();
            let stream: LLMStream = Box::pin(futures::stream::iter((0..12).map(move |i| {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(LLMChunk::Token(i.to_string()))
            })));
            let (send, done) = tokio::sync::oneshot::channel();
            let mut request = Box::pin(async { Ok(Ok(stream)) });
            let cancel = CancellationToken::new();
            let mut gate = Box::pin(receive_while_committing(
                request.as_mut(),
                async { done.await.unwrap() },
                &cancel,
                None,
            ));
            assert!(futures::poll!(&mut gate).is_pending());
            assert_eq!(seen.load(Ordering::SeqCst), 8);
            if fail {
                send.send(Err(AgentError::LLMNonRetryable("disk".into())))
                    .unwrap();
                assert!(matches!(gate.await, Err(AgentError::LLMNonRetryable(_))));
                assert_eq!(seen.load(Ordering::SeqCst), 8);
            } else {
                send.send(Ok(())).unwrap();
                let mut stream = gate.await.unwrap().unwrap().unwrap();
                for i in 0..12 {
                    assert!(
                        matches!(stream.next().await,Some(Ok(LLMChunk::Token(t))) if t==i.to_string())
                    );
                }
                assert!(stream.next().await.is_none());
            }
        }
    }

    #[tokio::test]
    async fn observation_handoff_writer_first_preserves_request_and_cancellation_drops_both() {
        let cancel = CancellationToken::new();
        let (send, rx) = tokio::sync::oneshot::channel::<()>();
        let mut request = Box::pin(async {
            rx.await.unwrap();
            Err(AgentError::Cancelled)
        });
        assert!(
            receive_while_committing(request.as_mut(), async { Ok(()) }, &cancel, None)
                .await
                .unwrap()
                .is_none()
        );
        send.send(()).unwrap();
        assert!(matches!(request.await, Err(AgentError::Cancelled)));

        let (release, commit) = tokio::sync::oneshot::channel::<()>();
        let stream: LLMStream = Box::pin(futures::stream::pending());
        let mut request = Box::pin(async { Ok(Ok(stream)) });
        let mut gate = Box::pin(receive_while_committing(
            request.as_mut(),
            async {
                commit.await.unwrap();
                Ok(())
            },
            &cancel,
            None,
        ));
        assert!(futures::poll!(&mut gate).is_pending());
        drop(gate);
        assert!(release.send(()).is_err());
    }

    #[tokio::test]
    async fn observation_handoff_preserves_short_stream_and_error_once() {
        let cancel = CancellationToken::new();
        for error in [false, true] {
            let mut frames = vec![Ok(LLMChunk::Token("one".into()))];
            if error {
                frames.push(Err(bamboo_llm::LLMError::RequestFailed("failed".into())));
            }
            let stream: LLMStream = Box::pin(futures::stream::iter(frames));
            let mut request = Box::pin(async { Ok(Ok(stream)) });
            let mut result = receive_while_committing(
                request.as_mut(),
                async {
                    tokio::task::yield_now().await;
                    Ok(())
                },
                &cancel,
                None,
            )
            .await
            .unwrap()
            .unwrap()
            .unwrap();
            assert!(matches!(result.next().await,Some(Ok(LLMChunk::Token(t))) if t=="one"));
            if error {
                assert!(matches!(result.next().await, Some(Err(_))));
            }
            assert!(result.next().await.is_none());
        }
    }
}
