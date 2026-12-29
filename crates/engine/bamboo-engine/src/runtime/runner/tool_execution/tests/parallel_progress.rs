use super::*;
use futures::stream::FuturesOrdered;
use std::sync::atomic::AtomicBool;
use tokio::sync::Barrier;
use tokio_util::sync::CancellationToken;

// The second call owns the same permit the event forwarder needs. Its
// asynchronous authority check is allowed to finish after the first tool.
struct Window {
    entered: Barrier,
    finish: CancellationToken,
    fence: tokio::sync::Mutex<()>,
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl ToolExecutor for Window {
    async fn execute(
        &self,
        _: &ToolCall,
    ) -> bamboo_agent_core::tools::executor::Result<ToolResult> {
        unreachable!()
    }
    async fn execute_with_context_outcome(
        &self,
        call: &ToolCall,
        _: ToolExecutionContext<'_>,
    ) -> bamboo_agent_core::tools::executor::Result<ToolOutcome> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let guard = if call.id == "second" {
            Some(self.fence.lock().await)
        } else {
            None
        };
        self.entered.wait().await;
        if call.id != "first" {
            self.finish.cancelled().await;
        }
        drop(guard);
        Ok(ToolOutcome::Completed(ToolResult::text(
            true,
            call.id.clone(),
        )))
    }
    fn list_tools(&self) -> Vec<ToolSchema> {
        cap_executor(true, false).list_tools()
    }
    fn call_parallel_classification(
        &self,
        _: &ToolCall,
    ) -> (bamboo_agent_core::tools::ToolMutability, bool) {
        (bamboo_agent_core::tools::ToolMutability::ReadOnly, true)
    }
}

#[tokio::test(start_paused = true)]
async fn applying_first_result_does_not_park_siblings_needed_to_drain_events() {
    let window = Arc::new(Window {
        entered: Barrier::new(3),
        finish: CancellationToken::new(),
        fence: tokio::sync::Mutex::new(()),
        calls: AtomicUsize::new(0),
    });
    let tools: Arc<dyn ToolExecutor> = window.clone();
    let schemas = Arc::<[_]>::from(tools.list_tools());
    let callable = legacy_effective_callable_set(&schemas);
    let llm: Arc<dyn LLMProvider> = Arc::new(BoundaryNoopProvider);
    // Two start events per call, then the first lifecycle finish. Applying
    // ToolComplete must wait for the reader to release channel capacity.
    let (tx, mut rx) = mpsc::channel(7);
    let mut session = Session::new("window", "model");
    let sid = session.id.clone();
    let config = crate::runtime::config::AgentLoopConfig::default();
    let frame = crate::runtime::runner::round_frame::RoundFrame {
        model_name: "model",
        session_id: &sid,
        round_id: "pressure",
        turn: 0,
        debug_enabled: false,
        event_tx: &tx,
        metrics_collector: None,
        config: &config,
        llm: &llm,
        tools: &tools,
    };
    let ids = ["first", "second", "third"];
    let calls = ids.map(|id| named_call(id, "cap_probe"));
    let run = async {
        execute_round_tool_calls(RoundToolExecution {
            tool_calls: &calls,
            frame: &frame,
            session: &mut session,
            runtime_state: &mut AgentRuntimeState::new(&sid),
            policy_guard: &mut super::super::ToolPolicyGuard::default(),
            task_context: &mut None,
            compression_model_name: None,
            tool_schemas: &schemas,
            effective_callable_set: &callable,
        })
        .await
        .unwrap();
    };
    let reader = async {
        while tx.capacity() > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        assert!(window.fence.try_lock().is_err());
        window.finish.cancel();
        drop(window.fence.lock().await);
        let mut replies = Vec::new();
        while replies.len() != ids.len() {
            if let AgentEvent::ToolComplete { tool_call_id, .. } = rx.recv().await.unwrap() {
                replies.push(tool_call_id);
            }
        }
        replies
    };
    let (_, replies) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        tokio::join!(biased; run, reader)
    })
    .await
    .expect("a pending sibling must release the event writer");
    assert_eq!(replies, ids);
    assert_eq!(window.calls.load(Ordering::SeqCst), ids.len());
    assert_eq!(
        session
            .messages
            .iter()
            .filter_map(|m| m.tool_call_id.as_deref())
            .collect::<Vec<_>>(),
        ids
    );
}

#[tokio::test]
async fn ready_application_does_not_advance_or_detach_siblings() {
    let (send, mut recv) = tokio::sync::oneshot::channel::<()>();
    let polled = AtomicBool::new(false);
    let flag = &polled;
    let mut pending = FuturesOrdered::new();
    pending.push_back(async move {
        flag.store(true, Ordering::SeqCst);
        let _ = send.send(());
    });
    let mut window = super::super::admitted::Admitted::new(pending, true);
    assert_eq!(
        window.while_applying(async { Err::<(), _>("stop") }).await,
        Err("stop")
    );
    drop(window);
    assert_eq!(
        recv.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Closed)
    );
    assert!(!polled.load(Ordering::SeqCst));
}

#[tokio::test]
async fn buffered_results_keep_submission_order_through_exhaustion() {
    let mut pending = FuturesOrdered::new();
    let ready = Arc::new(tokio::sync::Notify::new());
    for i in 0..3 {
        let ready = ready.clone();
        pending.push_back(async move {
            if i == 0 {
                tokio::task::yield_now().await;
                ready.notify_one();
            }
            i
        });
    }
    let mut window = super::super::admitted::Admitted::new(pending, true);
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        window.while_applying(ready.notified()),
    )
    .await
    .unwrap();
    for i in 0..3 {
        assert_eq!(window.next().await, Some(i));
    }
    assert_eq!(window.next().await, None);
}

#[tokio::test]
async fn abort_after_yield_does_not_advance_a_mixed_window() {
    let mut pending = FuturesOrdered::new();
    pending.push_back(async { panic!("a waiting write must not run during an aborting hook") });
    let mut window = super::super::admitted::Admitted::new(pending, false);
    let abort = async {
        tokio::task::yield_now().await;
        Err::<(), _>("stop")
    };
    assert_eq!(window.while_applying(abort).await, Err("stop"));
}

#[tokio::test]
async fn cancelling_a_blocked_application_drops_in_flight_reads() {
    let fence = tokio::sync::Mutex::new(());
    let mut pending = FuturesOrdered::new();
    pending.push_back(async {
        let _guard = fence.lock().await;
        std::future::pending::<()>().await;
    });
    {
        let mut window = super::super::admitted::Admitted::new(pending, true);
        let run = window.while_applying(std::future::pending::<()>());
        tokio::pin!(run);
        assert!(futures::poll!(&mut run).is_pending());
        assert!(fence.try_lock().is_err());
    }
    assert!(fence.try_lock().is_ok());
}
