use super::*;
use bamboo_agent_core::{storage::Storage, AgentHook};
use bamboo_domain::{
    SessionActivationPolicy, SessionInboxLimits, SessionInboxPort, SessionMessageBody,
    SessionMessageContent, SessionMessageEnvelope, SessionMessageId, SessionMessageKind,
    SessionMessageSource, SessionRuntimeInstruction,
};

#[derive(Default)]
pub(super) struct BackgroundHook {
    pub(super) jobs: Mutex<Vec<bamboo_tools::tools::exec_command::BackgroundExecJob>>,
}

impl crate::runtime::config::BashResumeHook for BackgroundHook {
    fn arrange_bash_self_resume(&self, _: String, _: Vec<String>) {
        panic!("exec handoff must use its capable hook");
    }

    fn supports_background_exec(&self) -> bool {
        true
    }

    fn arrange_exec_self_resume(
        &self,
        job: bamboo_tools::tools::exec_command::BackgroundExecJob,
        _: chrono::DateTime<Utc>,
    ) {
        self.jobs.lock().unwrap().push(job);
    }
}

struct PollMonitoredExec {
    handle: String,
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl LLMProvider for PollMonitoredExec {
    async fn chat_stream(
        &self,
        messages: &[Message],
        _: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        let round = self.calls.fetch_add(1, Ordering::SeqCst);
        if round > 0 {
            assert_eq!(round, 1);
            assert!(messages
                .iter()
                .any(|message| message.content.contains("monitor-finished")));
            assert!(!messages
                .iter()
                .any(|message| { message.content.contains("[runtime_progress_feedback_v1]") }));
            return Ok(Box::pin(stream::iter([
                Ok(LLMChunk::Token("Observed exit 7.".into())),
                Ok(LLMChunk::Done),
            ])));
        }
        Ok(Box::pin(stream::iter([
            Ok(LLMChunk::ToolCalls(
                (0..8)
                    .map(|index| {
                        tool_call(
                            &format!("monitor-followup-{round}-{index}"),
                            "write_stdin",
                            json!({"session_id": self.handle, "yield_time_ms": 250}),
                        )
                    })
                    .collect(),
            )),
            Ok(LLMChunk::Done),
        ])))
    }
}

struct DeliverExecAfterPolling {
    monitor: Arc<BackgroundHook>,
    gate: PathBuf,
    inbox: Arc<dyn SessionInboxPort>,
    persistence: Arc<bamboo_storage::LockedSessionStore>,
}

#[async_trait::async_trait]
impl AgentHook for DeliverExecAfterPolling {
    fn point(&self) -> AgentHookPoint {
        AgentHookPoint::AfterRound
    }

    async fn run(&self, _: AgentHookPoint, payload: &HookPayload, session: &Session) -> HookResult {
        if !matches!(payload, HookPayload::Round { round: 1 }) {
            return HookResult::Continue;
        }
        // The quiet batch is paired. Release the actual process and admit
        // its terminal capture before the next round can spend diagnostics.
        let job = self.monitor.jobs.lock().unwrap().pop().unwrap();
        tokio::time::resume();
        tokio::fs::write(&self.gate, b"release").await.unwrap();
        let result = tokio::time::timeout(Duration::from_secs(5), job.completion())
            .await
            .unwrap();
        let owner = bamboo_domain::BackgroundExecWaitOwner::capture(session, &result.bash_id)
            .expect("the same Run is still waiting for this result");
        let data = json!({
            "session_id": result.session_id,
            "exec_session_id": result.bash_id,
            "status": result.status,
            "exit_code": result.exit_code,
            "result": result.output_tail,
            "wait_owner": owner,
        });
        assert_eq!(data["exit_code"], 7);
        let completion = SessionMessageEnvelope {
            id: SessionMessageId::stable("background_exec_completion", &data),
            target_session_id: session.id.clone(),
            source: SessionMessageSource::Runtime {
                subsystem: "background_exec".into(),
            },
            kind: SessionMessageKind::RuntimeInstruction,
            body: SessionMessageBody::RuntimeInstruction(SessionRuntimeInstruction {
                instruction: "background_exec_completed".into(),
                content: Some(SessionMessageContent::text(result.output_tail)),
                data: Some(data),
                provider_message: None,
            }),
            correlation_id: Some(result.bash_id),
            created_at: Utc::now(),
            thread_id: None,
            in_reply_to: None,
            attempt: None,
        };
        let receipt = self
            .inbox
            .deliver_runtime_for_target(&completion, session.created_at)
            .await
            .unwrap();
        self.inbox
            .mark_message_activation_eligible(
                &session.id,
                &receipt,
                SessionActivationPolicy::RespectSpecificWait,
            )
            .await
            .unwrap();
        self.persistence
            .update_runtime_config(&session.id, |durable| {
                durable
                    .agent_runtime_state
                    .as_mut()
                    .unwrap()
                    .waiting_for_bash = None;
                durable.metadata.remove("runtime.background_exec_id");
            })
            .await
            .unwrap()
            .unwrap();
        HookResult::Continue
    }
}

#[tokio::test(start_paused = true)]
async fn background_exec_completion_at_the_quiet_boundary_reaches_the_model() {
    let dir = tempfile::tempdir().unwrap();
    let gate = dir.path().join("release");
    let _release = ReleaseGate(gate.clone());
    let quoted = gate.to_string_lossy().replace('\'', "'\\''");
    let (mut session, mut config, mut state) = fixture("quiet-background-followup");
    config.run_budget.max_rounds = None;
    let hook = Arc::new(BackgroundHook::default());
    config.bash_resume_hook = Some(hook.clone());
    let executor = Arc::new(yielding_executor());
    let (tx, _rx) = mpsc::channel(256);
    // Reconstruct a wait persisted before exec_command became pull-only.
    let mut ctx = ToolCtx::none("legacy-exec");
    ctx.session_id = Some(Arc::from(session.id.as_str()));
    let command =
        format!("while [ ! -f '{quoted}' ]; do sleep 0.01; done; printf monitor-finished; exit 7");
    let ToolOutcome::Completed(start) = executor
        .registry()
        .get("exec_command")
        .unwrap()
        .invoke(json!({"cmd": command, "yield_time_ms": 250}), ctx)
        .await
        .unwrap()
    else {
        panic!("expected an exec handle")
    };
    let started: Value = serde_json::from_str(&start.result).unwrap();
    let handle = started["session_id"].as_str().unwrap().to_owned();
    let job =
        bamboo_tools::tools::exec_command::reserve_background_job(&session.id, &handle).unwrap();
    hook.jobs.lock().unwrap().push(job);
    state.runtime_state.waiting_for_bash = Some(WaitingForBashState::for_bash(
        vec![handle.clone()],
        Utc::now(),
    ));
    session
        .metadata
        .insert("runtime.background_exec_id".into(), handle.clone());
    let mut handoff = Message::assistant("Monitoring the command.", None);
    handoff.metadata = Some(json!({
        "runtime_kind": "background_exec_wait",
        "source": "runtime",
        "exec_session_id": handle,
        "run_id": state.runtime_state.run_id,
    }));
    session.add_message(handoff);
    tokio::time::advance(Duration::from_secs(90)).await;
    session.add_message(Message::user("Keep waiting for the existing command."));
    state.runtime_state.status = bamboo_domain::AgentStatusState::Running;
    state.runtime_state.suspension = None;
    {
        let store = Arc::new(
            bamboo_storage::SessionStoreV2::new(dir.path().to_path_buf())
                .await
                .unwrap(),
        );
        state_bridge::write_runtime_state(&mut session, &state.runtime_state);
        store.save_session(&session).await.unwrap();
        let persistence = Arc::new(bamboo_storage::LockedSessionStore::new(store.clone()));
        let inbox = Arc::new(bamboo_storage::FileSessionInbox::new(
            store.clone(),
            SessionInboxLimits::default(),
        ));
        let mut hooks = crate::runtime::HookRunner::new();
        hooks.register(Arc::new(DeliverExecAfterPolling {
            monitor: hook.clone(),
            gate: gate.clone(),
            inbox: inbox.clone(),
            persistence: persistence.clone(),
        }));
        config.storage = Some(store);
        config.persistence = Some(persistence);
        config.session_inbox = Some(inbox);
        config.hook_runner = Arc::new(hooks);
    }
    let followup = Arc::new(PollMonitoredExec {
        handle: handle.clone(),
        calls: AtomicUsize::new(0),
    });
    let complete = run_pipeline(
        &mut session,
        &tx,
        followup.clone(),
        executor,
        &CancellationToken::new(),
        &mut config,
        &mut state,
    )
    .await
    .unwrap();

    assert!(!session.metadata.contains_key("runtime.completion_reason"));
    assert!(complete);
    assert_eq!(followup.calls.load(Ordering::SeqCst), 2);
    assert!(state.runtime_state.waiting_for_bash.is_none());
    assert!(hook.jobs.lock().unwrap().is_empty());
    assert!(session
        .messages
        .iter()
        .any(|message| message.content == "Observed exit 7."));
}
