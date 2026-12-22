struct ExecReleaseGate(std::path::PathBuf);

impl Drop for ExecReleaseGate {
    fn drop(&mut self) {
        let _ = std::fs::write(&self.0, b"release");
    }
}

#[tokio::test]
async fn background_exec_live_diagnostics_resume_owned_root_once_and_leave_command_pullable() {
    use bamboo_domain::ActorActivationFinish;
    use bamboo_tools::tools::exec_command::reserve_background_job;

    let (temp, store, inbox, coordinator, provider) = actor_exec_fixture().await;
    let gate = temp.path().join("finish-poller");
    let _release = ExecReleaseGate(gate.clone());
    let id = "background-live-diagnostics";
    let tools = bamboo_tools::BuiltinToolExecutor::new();
    let mut ctx = bamboo_agent_core::ToolCtx::none("live-poller");
    ctx.session_id = Some(Arc::from(id));
    let command = format!(
        "while [ ! -f '{}' ]; do echo '00:27:35 json.decoder.JSONDecodeError: untrusted-text'; sleep 0.15; done; exit 7",
        gate.to_string_lossy().replace('\'', "'\\''")
    );
    let bamboo_agent_core::ToolOutcome::Completed(started) = tools
        .registry()
        .get("exec_command")
        .unwrap()
        .invoke(
            serde_json::json!({"cmd": command, "yield_time_ms": 250}),
            ctx.clone(),
        )
        .await
        .unwrap()
    else {
        panic!("ordinary exec");
    };
    let started: serde_json::Value = serde_json::from_str(&started.result).unwrap();
    let handle = started["session_id"].as_str().unwrap();
    let (mut session, runtime) = noticed_exec_wait(id, handle);
    session.set_host_run_id(&runtime.run_id);
    session.title_generated = true;
    store.save_session(&session).await.unwrap();
    let mut prior = coordinator
        .agent
        .persistence()
        .bind_root_actor_execution(&session, &runtime.run_id)
        .await
        .unwrap()
        .unwrap();
    prior
        .directory
        .finish_activation(
            &prior.owner.fence,
            Utc::now(),
            ActorActivationFinish::Succeeded,
        )
        .await
        .unwrap();
    prior.disarm_abandonment();
    let saved = store.load_session(id).await.unwrap().unwrap();
    let owner = BackgroundExecWaitOwner::capture(&saved, handle).unwrap();
    let mut job = reserve_background_job(id, handle).unwrap();
    // An obsolete monitor cannot disturb the retained stream of a newer run.
    let (obsolete, _) = saved_exec_wait(id, handle);
    let stale = BackgroundExecWaitOwner::capture(&obsolete, handle).unwrap();
    let mut runner = AgentRunner::new();
    runner.status = AgentStatus::Completed;
    let publication = runner.event_publication.clone();
    coordinator
        .agent_runners
        .write()
        .await
        .insert(id.into(), runner);
    assert!(matches!(
        coordinator
            .try_review_exec(&mut job, &stale, Utc::now())
            .await
            .unwrap(),
        BoundWaitResume::Superseded
    ));
    assert!(Arc::ptr_eq(
        &coordinator.agent_runners.read().await[id].event_publication,
        &publication
    ));
    coordinator.agent_runners.write().await.remove(id);

    let result = tokio::time::timeout(
        Duration::from_secs(10),
        coordinator.monitor_exec(&mut job, Some(&owner), Duration::from_millis(50)),
    )
    .await
    .expect("the provider must resume before the wrapper exits");
    assert!(result.is_none());
    let next = reserve_background_job(id, handle).expect("the same command can be monitored again");
    drop(job);
    assert!(reserve_background_job(id, handle).is_none());
    assert!(
        next.running_preview().await.is_none(),
        "one review per command"
    );
    wait_for_actor_startup_to_settle(&coordinator, id).await;
    let saved = store.load_session(id).await.unwrap().unwrap();
    assert!(read_runtime_state(&saved).waiting_for_bash.is_none());
    assert!(!saved.metadata.contains_key("runtime.background_exec_id"));
    let notices = bash_resume_notices(&saved).collect::<Vec<_>>();
    assert_eq!(notices.len(), 1);
    let notice = notices[0];
    assert!(notice.content.contains(handle));
    assert!(notice.content.contains("Completion is not confirmed"));
    assert!(!notice.content.contains("untrusted-text"));
    {
        let calls = provider.0.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert!(calls[0].contains(&notice.id));
    }
    assert_eq!(inbox.inspect(id).await.unwrap().pending, 0);
    tokio::fs::write(&gate, b"release").await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(5), next.completion())
        .await
        .unwrap();
    assert_eq!(result.exit_code, Some(7));
    let bamboo_agent_core::ToolOutcome::Completed(pulled) = tools
        .registry()
        .get("write_stdin")
        .unwrap()
        .invoke(serde_json::json!({"session_id": handle}), ctx)
        .await
        .unwrap()
    else {
        panic!("ordinary pull");
    };
    let pulled: serde_json::Value = serde_json::from_str(&pulled.result).unwrap();
    assert!(pulled["output"]
        .as_str()
        .unwrap()
        .contains("untrusted-text"));
    assert_eq!(pulled["exit_code"], 7);
}

#[tokio::test]
async fn background_exec_terminal_result_is_durable_wakes_once_and_remains_pullable() {
    assert_background_exec_terminal_delivery(false).await;
}

#[tokio::test]
async fn missing_background_exec_wait_rearms_live_capture_on_periodic_sweep() {
    assert_background_exec_terminal_delivery(true).await;
}

async fn assert_background_exec_terminal_delivery(repair_wait: bool) {
    let (temp, store, inbox, coordinator, reservations, launches) =
        completion_inbox_fixture().await;
    let gate = temp.path().join("exec-release");
    let _release = ExecReleaseGate(gate.clone());
    let mut session = Session::new("background-exec-inbox", "model");
    let tools = bamboo_tools::BuiltinToolExecutor::new();
    let mut ctx = bamboo_agent_core::ToolCtx::none("start-background-inbox");
    ctx.session_id = Some(Arc::from(session.id.as_str()));
    let command = format!(
        "while [ ! -f '{}' ]; do sleep 0.01; done; printf inbox-result; exit 7",
        gate.to_string_lossy().replace('\'', "'\\''")
    );
    let bamboo_agent_core::ToolOutcome::Completed(started) = tools
        .registry()
        .get("exec_command")
        .unwrap()
        .invoke(
            serde_json::json!({"cmd": command, "yield_time_ms": 250}),
            ctx.clone(),
        )
        .await
        .unwrap()
    else {
        panic!("ordinary exec");
    };
    let started: serde_json::Value = serde_json::from_str(&started.result).unwrap();
    let handle = started["session_id"].as_str().unwrap().to_owned();
    let mut runtime = AgentRuntimeState::new("background-inbox-run");
    runtime.status = AgentStatusState::Suspended;
    let suspended_at = Utc::now();
    if !repair_wait {
        runtime.waiting_for_bash = Some(bamboo_domain::WaitingForBashState::for_bash(
            vec![handle.clone()],
            suspended_at,
        ));
    }
    runtime.suspension = Some(SuspensionState {
        reason: "waiting_for_bash".into(),
        suspended_at,
        resumable: true,
        hook_point: None,
    });
    write_runtime_state(&mut session, &runtime);
    session.set_last_run_status("suspended");
    session
        .metadata
        .insert("runtime.suspend_reason".into(), "waiting_for_bash".into());
    session
        .metadata
        .insert("runtime.background_exec_id".into(), handle.clone());
    store.save_session(&session).await.unwrap();
    assert!(coordinator.supports_background_exec());
    if repair_wait {
        coordinator.sweep_child_waits(&mut HashMap::new()).await;
        let rearmed = store.load_session(&session.id).await.unwrap().unwrap();
        let wait = read_runtime_state(&rearmed).waiting_for_bash.unwrap();
        assert_eq!(wait.bash_ids, [handle.as_str()]);
        assert_eq!(wait.registered_at, suspended_at);
        assert_eq!(launches.load(Ordering::SeqCst), 0);
    } else {
        let job =
            bamboo_tools::tools::exec_command::reserve_background_job(&session.id, &handle).unwrap();
        coordinator.arrange_bound_exec_self_resume(job, &session);
    }
    tokio::fs::write(&gate, b"release").await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while inbox.inspect(&session.id).await.unwrap().pending == 0
            || launches.load(Ordering::SeqCst) == 0
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let saved = store.load_session(&session.id).await.unwrap().unwrap();
    assert!(read_runtime_state(&saved).waiting_for_bash.is_none());
    assert!(!saved.metadata.contains_key("runtime.background_exec_id"));
    assert_eq!(reservations.load(Ordering::SeqCst), 1);
    assert_eq!(launches.load(Ordering::SeqCst), 1);
    let claim = inbox.claim(&session.id, 1).await.unwrap().remove(0);
    let SessionMessageBody::RuntimeInstruction(instruction) = &claim.envelope.body else {
        panic!("typed runtime completion");
    };
    assert_eq!(instruction.instruction, "background_exec_completed");
    let data = instruction.data.as_ref().unwrap();
    let result: serde_json::Value = serde_json::from_str(data["result"].as_str().unwrap()).unwrap();
    assert_eq!(result["exit_code"], 7);
    assert_eq!(result["output"], "inbox-result");
    let provider = claim.envelope.to_provider_message().unwrap();
    assert!(provider.content.contains("write_stdin"));
    assert!(!provider.content.contains("BashOutput"));
    assert!(provider.metadata.as_ref().unwrap()["hidden_from_ui"]
        .as_bool()
        .unwrap());
    coordinator
        .deliver_shell_completion(
            BashCompletionInfo {
                session_id: session.id.clone(),
                bash_id: handle.clone(),
                command,
                status: "completed".into(),
                exit_code: Some(7),
                output_tail: data["result"].as_str().unwrap().to_owned(),
            },
            ShellCompletionKind::Exec,
        )
        .await;
    assert_eq!(inbox.inspect(&session.id).await.unwrap().claimed, 1);
    assert_eq!(launches.load(Ordering::SeqCst), 1);
    let bamboo_agent_core::ToolOutcome::Completed(pulled) = tools
        .registry()
        .get("write_stdin")
        .unwrap()
        .invoke(serde_json::json!({"session_id": handle}), ctx)
        .await
        .unwrap()
    else {
        panic!("ordinary pull");
    };
    let pulled: serde_json::Value = serde_json::from_str(&pulled.result).unwrap();
    assert_eq!(pulled["output"], "inbox-result");
    assert_eq!(pulled["exit_code"], 7);
}

#[tokio::test]
async fn background_exec_delivery_does_not_overwrite_an_active_human_conversation() {
    let (_temp, store, inbox, coordinator, _, launches) = completion_inbox_fixture().await;
    let mut session = Session::new("active-background-conversation", "model");
    session.add_message(Message::user("Continue discussing the next step."));
    let mut runtime = AgentRuntimeState::new("human-conversation-run");
    runtime.status = AgentStatusState::Running;
    runtime.waiting_for_bash = Some(bamboo_domain::WaitingForBashState::for_bash(
        vec!["previous-exec".into()],
        Utc::now(),
    ));
    write_runtime_state(&mut session, &runtime);
    session
        .metadata
        .insert("runtime.background_exec_id".into(), "previous-exec".into());
    store.save_session(&session).await.unwrap();
    let router = coordinator.agent.activation_router().unwrap().clone();
    let mut registration = router
        .register_session_run(&session, "human-conversation-run")
        .await
        .unwrap();
    let mut runner = AgentRunner::new();
    runner.status = AgentStatus::Running;
    coordinator
        .agent_runners
        .write()
        .await
        .insert(session.id.clone(), runner);
    coordinator
        .deliver_shell_completion(
            BashCompletionInfo {
                session_id: session.id.clone(),
                bash_id: "previous-exec".into(),
                command: String::new(),
                status: "completed".into(),
                exit_code: Some(7),
                output_tail: r#"{"status":"completed","exit_code":7,"output":"late result"}"#
                    .into(),
            },
            ShellCompletionKind::Exec,
        )
        .await;
    let saved = store.load_session(&session.id).await.unwrap().unwrap();
    assert_eq!(read_runtime_state(&saved).status, AgentStatusState::Running);
    assert!(read_runtime_state(&saved).waiting_for_bash.is_none());
    assert_eq!(
        serde_json::to_value(&saved.messages).unwrap(),
        serde_json::to_value(&session.messages).unwrap()
    );
    assert_eq!(launches.load(Ordering::SeqCst), 0);
    assert_eq!(inbox.inspect(&session.id).await.unwrap().pending, 1);
    assert!(registration.notifications_mut().has_changed().unwrap());
}

fn noticed_exec_wait(id: &str, handle: &str) -> (Session, AgentRuntimeState) {
    let (mut session, runtime) = saved_exec_wait(id, handle);
    session.add_message(Message::user("Run a background check"));
    let mut notice = Message::assistant("Waiting for command", None);
    notice.metadata = Some(serde_json::json!({
        "source": "runtime",
        "runtime_kind": "background_exec_wait",
        "exec_session_id": handle,
        "run_id": runtime.run_id,
    }));
    session.add_message(notice);
    (session, runtime)
}

#[tokio::test]
async fn background_exec_human_followup_finishes_without_rearming_superseded_wait() {
    use bamboo_domain::ActorActivationFinish;

    let (_temp, store, inbox, coordinator, provider) = actor_exec_fixture().await;
    let info = fixture_exec_result("human-inherits-background-wait");
    let (session, runtime) = noticed_exec_wait(&info.session_id, &info.bash_id);
    let owner = BackgroundExecWaitOwner::capture(&session, &info.bash_id).unwrap();
    store.save_session(&session).await.unwrap();
    let mut prior = coordinator
        .agent
        .persistence()
        .bind_root_actor_execution(&session, &runtime.run_id)
        .await
        .unwrap()
        .unwrap();
    prior
        .directory
        .finish_activation(
            &prior.owner.fence,
            Utc::now(),
            ActorActivationFinish::Succeeded,
        )
        .await
        .unwrap();
    prior.disarm_abandonment();

    let user = SessionMessageEnvelope::user_input(&session.id, "What is next?");
    inbox
        .deliver_with_activation_intent(&user, SessionActivationPolicy::InterruptSpecificWait, None)
        .await
        .unwrap();
    let router = coordinator.agent.activation_router().unwrap();
    router
        .reconcile_wake(&session.id, Utc::now())
        .await
        .unwrap();
    wait_for_actor_startup_to_settle(&coordinator, &session.id).await;
    assert!(inbox.was_admitted(&session.id, &user.id).await.unwrap());
    let saved = store.load_session(&session.id).await.unwrap().unwrap();
    assert_eq!(saved.last_run_status().as_deref(), Some("completed"));
    assert!(!saved.has_runtime_wait());
    assert!(!saved.metadata.contains_key("runtime.background_exec_id"));

    coordinator
        .deliver_shell_completion_with_proof(
            info,
            ShellCompletionKind::Exec,
            Some(session.created_at),
            Some(owner),
            None,
            false,
        )
        .await;
    coordinator.sweep_child_waits(&mut HashMap::new()).await;
    wait_for_actor_startup_to_settle(&coordinator, &session.id).await;
    let latest = store.load_session(&session.id).await.unwrap().unwrap();
    assert!(!latest.persisted_wait_presence().1);
    assert_eq!(inbox.inspect(&session.id).await.unwrap().pending, 0);
    let calls = provider.0.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert!(calls[0].iter().any(|id| id == user.id.as_str()));
}

#[tokio::test]
async fn background_exec_recovery_never_retimestamps_wait_after_human_takeover() {
    let (_temp, store, inbox, coordinator, _, launches) = completion_inbox_fixture().await;
    let (mut session, mut runtime) = noticed_exec_wait("human-after-handoff", "original-handle");
    let user = Message::user("What is next?");
    runtime.set_last_human_input(bamboo_domain::HumanInputMark::user(user.created_at));
    session.add_message(user);
    session.add_message(Message::assistant("Review the previous results.", None));
    // Older versions lost the typed wait at startup and saved a new suspension
    // timestamp during the follow-up. It cannot authorize the earlier command.
    runtime.waiting_for_bash = None;
    runtime.suspension.as_mut().unwrap().suspended_at = Utc::now();
    write_runtime_state(&mut session, &runtime);
    store.save_session(&session).await.unwrap();

    let mut waits = HashMap::new();
    coordinator.sweep_child_waits(&mut waits).await;
    coordinator.sweep_child_waits(&mut waits).await;
    let saved = store.load_session(&session.id).await.unwrap().unwrap();
    assert!(!saved.has_runtime_wait());
    assert!(!saved.metadata.contains_key("runtime.background_exec_id"));
    assert_eq!(
        serde_json::to_value(&saved.messages).unwrap(),
        serde_json::to_value(&session.messages).unwrap()
    );
    assert_eq!(inbox.inspect(&session.id).await.unwrap().pending, 0);
    assert_eq!(launches.load(Ordering::SeqCst), 0);
}

#[test]
fn background_exec_takeover_requires_the_exact_prior_wait_and_no_stop() {
    let handle = "saved-exec";
    let (mut session, mut runtime) = noticed_exec_wait("human-takeover-guards", handle);
    let mut input = SessionMessageEnvelope::user_input(&session.id, "New task");
    let admission = crate::runtime::runner::state_bridge::stage_inbox_admission;
    let mut replay = session.clone();
    admission(&mut replay, &input, 1, true);
    assert_eq!(read_runtime_state(&replay), runtime);

    let mut stopped = session.clone();
    stopped.metadata.insert(
        format!(
            "{}{handle}",
            bamboo_domain::BACKGROUND_EXEC_STOP_RECEIPT_PREFIX
        ),
        "pending".into(),
    );
    admission(&mut stopped, &input, 1, false);
    assert!(stopped.persisted_wait_presence().1);

    let mut replaced = session.clone();
    runtime.waiting_for_bash.as_mut().unwrap().bash_ids = vec!["other".into()];
    write_runtime_state(&mut replaced, &runtime);
    admission(&mut replaced, &input, 1, false);
    assert_eq!(
        read_runtime_state(&replaced).waiting_for_bash,
        runtime.waiting_for_bash
    );

    input.created_at = session.created_at;
    admission(&mut session, &input, 1, false);
    assert!(session.persisted_wait_presence().1);
}

#[tokio::test]
async fn background_exec_superseded_wait_does_not_feed_or_wake_a_new_run() {
    let (_temp, store, inbox, coordinator, reservations, launches) =
        completion_inbox_fixture().await;
    let mut session = Session::new("superseded-exec-wait", "model");
    let info = fixture_exec_result(&session.id);
    session.add_message(Message::user("Original task"));
    let mut runtime = AgentRuntimeState::new("original-run");
    runtime.status = AgentStatusState::Suspended;
    runtime.waiting_for_bash = Some(bamboo_domain::WaitingForBashState::for_bash(
        vec![info.bash_id.clone()],
        Utc::now(),
    ));
    write_runtime_state(&mut session, &runtime);
    store.save_session(&session).await.unwrap();
    let owner = BackgroundExecWaitOwner::capture(&session, &info.bash_id).unwrap();
    let mut newer = session.clone();
    newer.add_message(Message::user("New task after the wait"));
    let mut new_runtime = AgentRuntimeState::new("new-human-run");
    new_runtime.status = AgentStatusState::Completed;
    write_runtime_state(&mut newer, &new_runtime);
    newer.set_last_run_status("completed");
    store.save_session(&newer).await.unwrap();

    coordinator
        .deliver_shell_completion_with_proof(
            info,
            ShellCompletionKind::Exec,
            Some(session.created_at),
            Some(owner),
            None,
            false,
        )
        .await;

    assert_eq!(
        inbox.inspect(&session.id).await.unwrap().pending,
        0,
        "an old command's output must not enter the new task's Inbox"
    );
    assert_eq!(reservations.load(Ordering::SeqCst), 0);
    assert_eq!(launches.load(Ordering::SeqCst), 0);
    let saved = store.load_session(&session.id).await.unwrap().unwrap();
    assert_eq!(read_runtime_state(&saved), new_runtime);
}

#[tokio::test]
async fn background_exec_queued_before_human_takeover_is_retired_with_its_result() {
    let (temp, store, inbox, coordinator, _, launches) = completion_inbox_fixture().await;
    for legacy in [false, true] {
        let id = if legacy {
            "queued-legacy-exec"
        } else {
            "queued-owned-exec"
        };
        let info = fixture_exec_result(id);
        let (mut session, _) = saved_exec_wait(id, &info.bash_id);
        let mut notice = Message::assistant("Original wait", None);
        notice.metadata = Some(serde_json::json!({
            "source": "runtime",
            "runtime_kind": "background_exec_wait",
            "exec_session_id": info.bash_id,
        }));
        session.add_message(notice);
        let owner = BackgroundExecWaitOwner::capture(&session, &info.bash_id).unwrap();
        store.save_session(&session).await.unwrap();
        let envelope = shell_completion_envelope(
            &info,
            ShellCompletionKind::Exec,
            (!legacy).then_some(&owner),
            None,
        );
        let receipt = inbox
            .deliver_runtime_for_target(&envelope, session.created_at)
            .await
            .unwrap();
        inbox
            .mark_message_activation_eligible(
                &session.id,
                &receipt,
                SessionActivationPolicy::RespectSpecificWait,
            )
            .await
            .unwrap();
        let mut latest = clear_completed_exec_wait(
            &coordinator.persistence,
            &session,
            &info.bash_id,
            &owner,
            |_| {},
        )
        .await
        .unwrap()
        .unwrap();
        assert!(inbox
            .inspect_wake_readiness(id, Utc::now())
            .await
            .unwrap()
            .ready
            .is_some());
        let user = Message::user("A newer task is taking over");
        let mut runtime = read_runtime_state(&latest);
        runtime.set_last_human_input(bamboo_domain::HumanInputMark::user(user.created_at));
        write_runtime_state(&mut latest, &runtime);
        latest.add_message(user);
        store.save_session(&latest).await.unwrap();

        assert!(inbox
            .inspect_wake_readiness(id, Utc::now())
            .await
            .unwrap()
            .ready
            .is_none());
        assert!(inbox.claim(id, 1).await.unwrap().is_empty());
        assert_eq!(inbox.inspect(id).await.unwrap().pending, 0);
        assert!(!inbox.was_admitted(id, &envelope.id).await.unwrap());
        let mut retained = std::fs::read_dir(
            temp.path().join("sessions").join(id).join("inbox/cancelled"),
        )
        .unwrap();
        let receipt = std::fs::read(retained.next().unwrap().unwrap().path()).unwrap();
        let receipt: serde_json::Value = serde_json::from_slice(&receipt).unwrap();
        assert_eq!(receipt["body"]["body"]["data"]["result"], info.output_tail);
        assert!(retained.next().is_none());
    }
    assert_eq!(launches.load(Ordering::SeqCst), 0);
}

struct BackgroundExecRecoveryLoadGate {
    inner: Arc<bamboo_storage::SessionStoreV2>,
    target: String,
    reads: AtomicUsize,
    pause_on_read: usize,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    fail_locked_read: bool,
}

const EXEC_RECOVERY_TEST_WAIT: Duration = Duration::from_secs(5);

impl BackgroundExecRecoveryLoadGate {
    fn install(
        coordinator: Arc<ChildCompletionCoordinator>,
        store: &Arc<bamboo_storage::SessionStoreV2>,
        target: &str,
        pause_on_read: usize,
        fail_locked_read: bool,
    ) -> (ChildCompletionCoordinator, Arc<Self>) {
        let mut coordinator = Arc::try_unwrap(coordinator).ok().unwrap();
        let gate = Arc::new(Self {
            inner: store.clone(),
            target: target.to_owned(),
            reads: AtomicUsize::new(0),
            pause_on_read,
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            fail_locked_read,
        });
        coordinator.storage = gate.clone();
        (coordinator, gate)
    }

    async fn wait_for_locked_load(
        &self,
        mut recovery: std::pin::Pin<&mut impl std::future::Future<Output = ()>>,
    ) {
        tokio::time::timeout(EXEC_RECOVERY_TEST_WAIT, async {
            tokio::select! {
                _ = recovery.as_mut() => panic!("backstop exited before its locked reload"),
                () = self.entered.notified() => {}
            }
        })
        .await
        .expect("recovery reaches its guarded load");
        assert_eq!(self.reads.load(Ordering::SeqCst), self.pause_on_read);
        assert!(session_resume_lock(&self.target).try_lock().is_err());
    }
}

#[async_trait]
impl Storage for BackgroundExecRecoveryLoadGate {
    async fn save_session(&self, session: &Session) -> std::io::Result<()> {
        self.inner.save_session(session).await
    }

    async fn load_session(&self, id: &str) -> std::io::Result<Option<Session>> {
        if id == self.target
            && self.reads.fetch_add(1, Ordering::SeqCst) + 1 == self.pause_on_read
        {
            self.entered.notify_one();
            self.release.notified().await;
            if self.fail_locked_read {
                return Err(std::io::Error::other(
                    "transient recovery fixture read failure",
                ));
            }
        }
        self.inner.load_session(id).await
    }

    async fn delete_session(&self, id: &str) -> std::io::Result<bool> {
        self.inner.delete_session(id).await
    }
}

fn saved_exec_wait(session_id: &str, handle: &str) -> (Session, AgentRuntimeState) {
    let mut session = Session::new(session_id, "model");
    let now = Utc::now();
    let mut waiting = AgentRuntimeState::new("original-background-run");
    waiting.status = AgentStatusState::Suspended;
    waiting.suspension = Some(SuspensionState {
        reason: "waiting_for_bash".into(),
        suspended_at: now,
        resumable: true,
        hook_point: None,
    });
    waiting.waiting_for_bash = Some(bamboo_domain::WaitingForBashState::for_bash(
        vec![handle.to_owned()],
        now,
    ));
    write_runtime_state(&mut session, &waiting);
    session.set_last_run_status("suspended");
    session
        .metadata
        .insert("runtime.suspend_reason".into(), "waiting_for_bash".into());
    session
        .metadata
        .insert("runtime.background_exec_id".into(), handle.into());
    (session, waiting)
}

fn bash_resume_notices(session: &Session) -> impl Iterator<Item = &Message> {
    session.messages.iter().filter(|message| {
        message.metadata.as_ref().is_some_and(|metadata| {
            metadata[RUNTIME_RESUME_MESSAGE_KIND_KEY] == BASH_COMPLETION_RESUME_KIND
        })
    })
}

#[tokio::test]
async fn missing_background_exec_wait_recovers_after_restart() {
    assert_missing_background_wait_resumes_owned_root(true).await;
}

#[tokio::test]
async fn missing_background_wait_without_handle_resumes_owned_root() {
    assert_missing_background_wait_resumes_owned_root(false).await;
}

async fn assert_missing_background_wait_resumes_owned_root(saved_handle: bool) {
    use bamboo_domain::ActorActivationFinish;

    let (_temp, store, inbox, coordinator, provider) = actor_exec_fixture().await;
    let handle = "missing-exec-wait-after-restart";
    let (mut session, mut runtime) = saved_exec_wait("restart-missing-background-wait", handle);
    runtime.waiting_for_bash = None;
    if !saved_handle {
        session.metadata.remove("runtime.background_exec_id");
        runtime.suspension.as_mut().unwrap().suspended_at -= chrono::Duration::minutes(1);
    }
    session.set_host_run_id(&runtime.run_id);
    session.title_generated = true;
    session.add_message(Message::user("Continue after the background command."));
    session.add_message(Message::assistant("The command is being monitored.", None));
    write_runtime_state(&mut session, &runtime);
    store.save_session(&session).await.unwrap();
    let mut prior = coordinator
        .agent
        .persistence()
        .bind_root_actor_execution(&session, &runtime.run_id)
        .await
        .unwrap()
        .unwrap();
    prior
        .directory
        .finish_activation(&prior.owner.fence, Utc::now(), ActorActivationFinish::Succeeded)
        .await
        .unwrap();
    prior.disarm_abandonment();
    let mut events = coordinator.get_or_create_event_sender(&session.id).await.subscribe();

    coordinator.reconcile_orphans_at_boot().await;
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if matches!(events.recv().await.unwrap(), AgentEvent::Token { content } if content == "done") {
                break;
            }
        }
    })
    .await
    .expect("the original Root continues through its actual owned provider");
    wait_for_actor_startup_to_settle(&coordinator, &session.id).await;
    coordinator.sweep_child_waits(&mut HashMap::new()).await;
    let recovered = store.load_session(&session.id).await.unwrap().unwrap();
    assert_eq!(recovered.created_at, session.created_at);
    assert!(read_runtime_state(&recovered).waiting_for_bash.is_none());
    assert!(!recovered.metadata.contains_key("runtime.suspend_reason"));
    assert!(!recovered.metadata.contains_key("runtime.background_exec_id"));
    let mut notices = bash_resume_notices(&recovered);
    let notice = notices.next().expect("one recovery notice");
    assert!(notices.next().is_none());
    assert_eq!(notice.content.contains(handle), saved_handle);
    assert!(notice.content.contains("Completion is not confirmed"));
    {
        let calls = provider.0.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert!(calls[0].contains(&notice.id));
    }
    assert_eq!(inbox.inspect(&session.id).await.unwrap().pending, 0);
}

#[tokio::test]
async fn missing_background_wait_without_handles_releases_after_grace() {
    let (_temp, store, inbox, coordinator, _, _) = completion_inbox_fixture().await;
    let (mut session, mut runtime) = saved_exec_wait("wait-without-saved-handle", "unused");
    runtime.waiting_for_bash = None;
    runtime.suspension = None;
    session.metadata.remove("runtime.background_exec_id");
    write_runtime_state(&mut session, &runtime);
    store.save_session(&session).await.unwrap();

    coordinator.reconcile_orphans_at_boot().await;
    let still_parked = store.load_session(&session.id).await.unwrap().unwrap();
    assert_eq!(
        still_parked.metadata["runtime.suspend_reason"],
        "waiting_for_bash"
    );
    assert!(still_parked.messages.is_empty());

    session.updated_at -= chrono::Duration::minutes(1);
    store.save_session(&session).await.unwrap();
    let mut wait_states = HashMap::new();
    coordinator.sweep_child_waits(&mut wait_states).await;
    coordinator.sweep_child_waits(&mut wait_states).await;

    let recovered = store.load_session(&session.id).await.unwrap().unwrap();
    assert_eq!(recovered.created_at, session.created_at);
    assert!(read_runtime_state(&recovered).waiting_for_bash.is_none());
    assert!(!recovered.metadata.contains_key("runtime.suspend_reason"));
    let mut notices = bash_resume_notices(&recovered);
    let notice = notices.next().expect("one recovery notice");
    assert!(notice.content.contains("Completion is not confirmed"));
    assert!(notices.next().is_none());
    assert_eq!(inbox.inspect(&session.id).await.unwrap().pending, 0);
}

#[tokio::test]
async fn missing_background_exec_wait_respects_durable_stop_intent() {
    let (_temp, store, inbox, coordinator, _, launches) = completion_inbox_fixture().await;
    let handle = "stopped-exec-with-missing-wait";
    let (session, mut runtime) = saved_exec_wait("stop-with-missing-background-wait", handle);
    store.save_session(&session).await.unwrap();
    assert_eq!(
        coordinator.stop_background_exec(&session.id, handle).await.unwrap(),
        BackgroundExecStopOutcome::Unconfirmed
    );
    let mut pending = store.load_session(&session.id).await.unwrap().unwrap();
    runtime.waiting_for_bash = None;
    write_runtime_state(&mut pending, &runtime);
    store.save_session(&pending).await.unwrap();

    coordinator.reconcile_orphans_at_boot().await;
    coordinator.sweep_child_waits(&mut HashMap::new()).await;

    let latest = store.load_session(&session.id).await.unwrap().unwrap();
    assert!(has_background_exec_stop(&latest, handle));
    assert!(read_runtime_state(&latest).waiting_for_bash.is_none());
    assert!(bash_resume_notices(&latest).next().is_none());
    assert_eq!(inbox.inspect(&session.id).await.unwrap().pending, 0);
    assert_eq!(launches.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn missing_background_exec_wait_yields_to_foreground_admitted_during_repair_load() {
    let (_temp, store, inbox, coordinator, _, launches) = completion_inbox_fixture().await;
    let (mut session, mut runtime) = saved_exec_wait("foreground-while-repair-loads", "saved-exec");
    runtime.waiting_for_bash = None;
    write_runtime_state(&mut session, &runtime);
    store.save_session(&session).await.unwrap();
    let (mut coordinator, gate) =
        BackgroundExecRecoveryLoadGate::install(coordinator, &store, &session.id, 1, false);
    coordinator.persistence = Arc::new(LockedSessionStore::new(gate.clone()));

    let recovery = coordinator.restore_missing_bash_wait(&session, &runtime);
    tokio::pin!(recovery);
    gate.wait_for_locked_load(recovery.as_mut()).await;
    let sender = coordinator.get_or_create_event_sender(&session.id).await;
    let SessionExecutionReserveOutcome::Reserved(foreground) =
        coordinator.reserve_session_execution(&session.id, &sender).await
    else {
        panic!("the foreground execution reserves before the old wait's repair writes");
    };
    gate.release.notify_one();
    tokio::time::timeout(EXEC_RECOVERY_TEST_WAIT, &mut recovery)
        .await
        .unwrap();

    let saved = store.load_session(&session.id).await.unwrap().unwrap();
    assert!(read_runtime_state(&saved).waiting_for_bash.is_none());
    assert!(bash_resume_notices(&saved).next().is_none());
    assert!(coordinator.sessions.get(&session.id).is_none());
    assert_eq!(inbox.inspect(&session.id).await.unwrap().pending, 0);
    assert_eq!(launches.load(Ordering::SeqCst), 0);
    foreground.abandon().await;
}

#[tokio::test]
async fn background_exec_recovery_retains_wake_when_foreground_enters_between_checks() {
    assert_recovery_survives_foreground(false).await;
}

#[tokio::test]
async fn background_exec_recovery_retains_wake_after_transient_locked_read_failure() {
    assert_recovery_survives_foreground(true).await;
}

async fn assert_recovery_survives_foreground(fail_locked_read: bool) {
    let (_temp, store, inbox, coordinator, _, launches) = completion_inbox_fixture().await;
    let handle = "restart-has-no-command-handle";
    let (mut session, waiting) = saved_exec_wait("recovered-background-exec", handle);
    store.save_session(&session).await.unwrap();
    let (coordinator, gate) =
        BackgroundExecRecoveryLoadGate::install(coordinator, &store, &session.id, 2, fail_locked_read);

    // Poll the real backstop inline so a failed assertion also cancels it.
    let recovery = coordinator.bash_self_resume(
        session.id.clone(),
        vec![handle.to_owned()],
        Some(session.created_at),
        waiting.waiting_for_bash.clone(),
    );
    tokio::pin!(recovery);
    gate.wait_for_locked_load(recovery.as_mut()).await;

    let run_id = "human-foreground-run";
    let mut foreground = waiting.clone();
    foreground.run_id = run_id.into();
    foreground.status = AgentStatusState::Running;
    foreground.suspension = None;
    write_runtime_state(&mut session, &foreground);
    session.set_last_run_status("running");
    session.add_message(Message::user("Continue the foreground discussion."));
    store.save_session(&session).await.unwrap();
    let mut registration = coordinator
        .agent
        .activation_router()
        .unwrap()
        .register_session_run(&session, run_id)
        .await
        .unwrap();
    let mut runner = AgentRunner::new();
    runner.status = AgentStatus::Running;
    runner.run_id = run_id.into();
    coordinator
        .agent_runners
        .write()
        .await
        .insert(session.id.clone(), runner);

    let lock = session_resume_lock(&session.id);
    gate.release.notify_one();
    let held = tokio::time::timeout(EXEC_RECOVERY_TEST_WAIT, async {
        // The foreground turn remains active even if the old retry budget
        // expires. Exiting the backstop and deferring both release the lock.
        tokio::select! {
            biased;
            _ = &mut recovery => panic!("backstop dropped the recovery wake while foreground owned the session"),
            held = lock.lock() => held,
        }
    })
    .await
    .expect("backstop releases the resume lock while the foreground turn is active");
    let active = store.load_session(&session.id).await.unwrap().unwrap();
    let active_runtime = read_runtime_state(&active);
    assert_eq!(active_runtime.status, AgentStatusState::Running);
    assert_eq!(active_runtime.waiting_for_bash, waiting.waiting_for_bash);
    assert_eq!(
        serde_json::to_value(&active.messages).unwrap(),
        serde_json::to_value(&session.messages).unwrap()
    );
    assert_eq!(inbox.inspect(&session.id).await.unwrap().pending, 0);
    assert_eq!(launches.load(Ordering::SeqCst), 0);

    session.add_message(Message::assistant("Foreground discussion finished.", None));
    write_runtime_state(&mut session, &waiting);
    session.set_last_run_status("suspended");
    store.save_session(&session).await.unwrap();
    registration.begin_finalization().await;
    registration.finish(0).await.unwrap();
    coordinator.agent_runners.write().await.remove(&session.id);
    drop(held);
    tokio::time::timeout(EXEC_RECOVERY_TEST_WAIT, &mut recovery)
        .await
        .expect("same backstop handles the wait when the foreground turn ends");

    let recovered = store.load_session(&session.id).await.unwrap().unwrap();
    assert_eq!(recovered.created_at, session.created_at);
    assert!(read_runtime_state(&recovered).waiting_for_bash.is_none());
    assert!(!recovered
        .metadata
        .contains_key("runtime.background_exec_id"));
    assert_eq!(recovered.messages.len(), session.messages.len() + 1);
    assert_eq!(
        serde_json::to_value(&recovered.messages[..session.messages.len()]).unwrap(),
        serde_json::to_value(&session.messages).unwrap()
    );
    let notice = recovered.messages.last().unwrap();
    let metadata = notice.metadata.as_ref().unwrap();
    assert_eq!(metadata[RUNTIME_RESUME_MESSAGE_HIDDEN_KEY], true);
    assert_eq!(
        metadata[RUNTIME_RESUME_MESSAGE_KIND_KEY],
        BASH_COMPLETION_RESUME_KIND
    );
    assert!(notice.content.contains(handle));
    assert!(notice.content.contains("Completion is not confirmed"));
    assert!(notice.content.contains("unknown outcome"));
}

#[tokio::test]
async fn background_exec_recovery_ignores_replaced_wait_or_session_with_same_handles() {
    for replace_session in [false, true] {
        let (_temp, store, inbox, coordinator, _, launches) = completion_inbox_fixture().await;
        let handle = "missing-command-handle";
        let (mut session, mut runtime) = saved_exec_wait("replaced-background-exec", handle);
        store.save_session(&session).await.unwrap();
        let original_birth = session.created_at;
        let expected_wait = runtime.waiting_for_bash.clone().unwrap();
        let (coordinator, gate) =
            BackgroundExecRecoveryLoadGate::install(coordinator, &store, &session.id, 2, false);
        let recovery = coordinator.bash_self_resume(
            session.id.clone(),
            expected_wait.bash_ids.clone(),
            Some(original_birth),
            Some(expected_wait),
        );
        tokio::pin!(recovery);
        gate.wait_for_locked_load(recovery.as_mut()).await;

        if replace_session {
            assert!(store.delete_session(&session.id).await.unwrap());
            session = store
                .recreate_root_session(&session.id, "model")
                .await
                .unwrap();
            assert_ne!(session.created_at, original_birth);
            session.set_last_run_status("suspended");
            session
                .metadata
                .insert("runtime.suspend_reason".into(), "waiting_for_bash".into());
            session
                .metadata
                .insert("runtime.background_exec_id".into(), handle.into());
        } else {
            runtime.waiting_for_bash.as_mut().unwrap().registered_at +=
                chrono::Duration::seconds(1);
        }
        session.add_message(Message::user("The replacement owns this conversation."));
        write_runtime_state(&mut session, &runtime);
        store.save_session(&session).await.unwrap();
        gate.release.notify_one();
        tokio::time::timeout(EXEC_RECOVERY_TEST_WAIT, &mut recovery)
            .await
            .expect("locked backstop exits without handling the replacement");

        let latest = store.load_session(&session.id).await.unwrap().unwrap();
        assert_eq!(latest.created_at, session.created_at);
        assert_eq!(
            read_runtime_state(&latest).waiting_for_bash,
            runtime.waiting_for_bash
        );
        assert_eq!(
            serde_json::to_value(&latest.messages).unwrap(),
            serde_json::to_value(&session.messages).unwrap()
        );
        assert_eq!(inbox.inspect(&session.id).await.unwrap().pending, 0);
        assert_eq!(launches.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn background_exec_restart_or_wait_ceiling_never_claims_command_completion() {
    for timed_out in [false, true] {
        let message = exec_wait_resume_message(&["original-exec".into()], timed_out);
        assert!(message.content.contains("Completion is not confirmed"));
        assert!(message.content.contains("write_stdin"));
        assert!(message.content.contains("unknown outcome"));
        assert!(!message.content.contains("have completed"));
    }
}

#[tokio::test]
async fn background_exec_unconfirmed_stop_remains_retryable_and_blocks_its_wake() {
    let (_temp, store, inbox, coordinator, _, launches) = completion_inbox_fixture().await;
    let mut session = Session::new("unconfirmed-background-stop", "model");
    let handle = "b950aab2-3fcc-457c-9443-42d943ed1e49";
    session.set_host_run_id("original-wait-run");
    session.set_last_run_status("suspended");
    let mut runtime = read_runtime_state(&session);
    runtime.status = AgentStatusState::Suspended;
    runtime.suspension = Some(SuspensionState {
        reason: "waiting_for_bash".into(),
        suspended_at: Utc::now(),
        resumable: true,
        hook_point: None,
    });
    runtime.waiting_for_bash = Some(bamboo_domain::WaitingForBashState::for_bash(
        vec![handle.into()],
        Utc::now(),
    ));
    write_runtime_state(&mut session, &runtime);
    session
        .metadata
        .insert("runtime.background_exec_id".into(), handle.into());
    session
        .metadata
        .insert("runtime.suspend_reason".into(), "waiting_for_bash".into());
    let mut notice = Message::assistant("Command moved to background monitoring.", None);
    notice.metadata = Some(serde_json::json!({
        "runtime_kind": "background_exec_wait",
        "source": "runtime",
        "exec_session_id": handle,
    }));
    session.add_message(notice);
    store.save_session(&session).await.unwrap();

    assert_eq!(
        coordinator
            .stop_background_exec(&session.id, "different-exec")
            .await
            .unwrap(),
        BackgroundExecStopOutcome::NotCurrent
    );
    for _ in 0..2 {
        assert_eq!(
            coordinator
                .stop_background_exec(&session.id, handle)
                .await
                .unwrap(),
            BackgroundExecStopOutcome::Unconfirmed
        );
    }
    let pending = store.load_session(&session.id).await.unwrap().unwrap();
    assert_eq!(pending.last_run_status().as_deref(), Some("suspended"));
    assert_eq!(
        read_runtime_state(&pending).waiting_for_bash,
        runtime.waiting_for_bash
    );
    assert!(has_background_exec_stop(&pending, handle));

    // An in-flight writer assembled before Stop cannot discard the durable
    // intent or reactivate the selected command as a follow-up.
    coordinator
        .persistence
        .merge_save_runtime(&mut session)
        .await
        .unwrap();
    coordinator
        .deliver_shell_completion_for_lifetime(
            BashCompletionInfo {
                session_id: session.id.clone(),
                bash_id: handle.into(),
                command: String::new(),
                status: "completed".into(),
                exit_code: Some(0),
                output_tail: "late result".into(),
            },
            ShellCompletionKind::Exec,
            Some(session.created_at),
        )
        .await;
    let guard = session_resume_lock(&session.id);
    let held = guard.lock().await;
    coordinator
        .perform_bash_resume(
            &session.id,
            exec_wait_resume_message(&[handle.into()], false),
            session.created_at,
            runtime.waiting_for_bash.as_ref().unwrap(),
            0,
        )
        .await;
    assert_eq!(inbox.inspect(&session.id).await.unwrap().pending, 0);
    assert_eq!(launches.load(Ordering::SeqCst), 0);
    let pending = store.load_session(&session.id).await.unwrap().unwrap();
    assert!(has_background_exec_stop(&pending, handle));
    assert_eq!(
        read_runtime_state(&pending).waiting_for_bash,
        runtime.waiting_for_bash
    );
    drop(held);

    coordinator
        .deliver_shell_completion_with_proof(
            BashCompletionInfo {
                session_id: session.id.clone(),
                bash_id: handle.into(),
                command: String::new(),
                status: "killed".into(),
                exit_code: None,
                output_tail: String::new(),
            },
            ShellCompletionKind::Exec,
            Some(session.created_at),
            None,
            None,
            true,
        )
        .await;
    let stopped = store.load_session(&session.id).await.unwrap().unwrap();
    assert_eq!(stopped.last_run_status().as_deref(), Some("cancelled"));
    assert!(read_runtime_state(&stopped).waiting_for_bash.is_none());
    coordinator
        .persistence
        .merge_save_runtime(&mut session)
        .await
        .unwrap();
    assert_eq!(session.last_run_status().as_deref(), Some("cancelled"));
    assert!(read_runtime_state(&session).waiting_for_bash.is_none());
    assert_eq!(
        coordinator
            .stop_background_exec(&session.id, handle)
            .await
            .unwrap(),
        BackgroundExecStopOutcome::Stopped
    );
    assert_eq!(inbox.inspect(&session.id).await.unwrap().pending, 0);
    assert_eq!(launches.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn background_exec_does_not_deliver_into_a_recreated_session_lifetime() {
    let (_temp, store, inbox, coordinator, _, launches) = completion_inbox_fixture().await;
    let old = Session::new("reused-background-session", "model");
    let mut replacement = Session::new(&old.id, "model");
    replacement.created_at = old.created_at + chrono::Duration::seconds(1);
    store.save_session(&replacement).await.unwrap();
    coordinator
        .deliver_shell_completion_for_lifetime(
            BashCompletionInfo {
                session_id: old.id.clone(),
                bash_id: "old-command".into(),
                command: String::new(),
                status: "completed".into(),
                exit_code: Some(0),
                output_tail: "old result".into(),
            },
            ShellCompletionKind::Exec,
            Some(old.created_at),
        )
        .await;
    assert_eq!(inbox.inspect(&old.id).await.unwrap().pending, 0);
    assert_eq!(launches.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn background_exec_cache_publication_holds_the_same_lock_as_human_append() {
    let (_temp, store, _inbox, coordinator, _, _) = completion_inbox_fixture().await;
    let mut session = Session::new("background-cache-publish-lock", "model");
    let mut runtime = AgentRuntimeState::new("background-cache-run");
    runtime.waiting_for_bash = Some(bamboo_domain::WaitingForBashState::for_bash(
        vec!["exec-lock".into()],
        Utc::now(),
    ));
    write_runtime_state(&mut session, &runtime);
    store.save_session(&session).await.unwrap();
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let completing = session.clone();
    let publishing = coordinator.clone();
    let clear = tokio::spawn(async move {
        let cache = publishing.sessions.clone();
        clear_completed_exec_wait(
            &publishing.persistence,
            &completing,
            "exec-lock",
            &BackgroundExecWaitOwner::capture(&completing, "exec-lock").unwrap(),
            move |saved| {
                entered_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                cache.insert(
                    saved.id.clone(),
                    Arc::new(crate::SessionSnapshot::new(saved.clone())),
                );
            },
        )
        .await
        .unwrap();
    });
    tokio::time::timeout(Duration::from_secs(5), entered_rx)
        .await
        .unwrap()
        .unwrap();
    let acquiring = coordinator.persistence.acquire_lock(&session.id);
    tokio::pin!(acquiring);
    assert!(
        futures::poll!(acquiring.as_mut()).is_pending(),
        "a Human writer must not enter between durable clear and cache publication"
    );
    release_tx.send(()).unwrap();
    clear.await.unwrap();
    drop(acquiring.await);
    coordinator
        .persistence
        .update_runtime_config_and_publish(
            &session.id,
            |latest| {
                latest.add_message(Message::user("new Human append after completion"));
            },
            |saved| {
                coordinator.sessions.insert(
                    saved.id.clone(),
                    Arc::new(crate::SessionSnapshot::new(saved.clone())),
                );
            },
        )
        .await
        .unwrap();
    let durable = store.load_session(&session.id).await.unwrap().unwrap();
    let cached = coordinator
        .sessions
        .get(&session.id)
        .unwrap()
        .value()
        .read();
    assert_eq!(
        serde_json::to_value(&durable.messages).unwrap(),
        serde_json::to_value(&cached.messages).unwrap()
    );
    assert!(cached
        .messages
        .iter()
        .any(|message| message.content == "new Human append after completion"));
}

#[derive(Default)]
struct ExactStartupProvider(StdMutex<Vec<Vec<String>>>);

#[async_trait]
impl bamboo_llm::LLMProvider for ExactStartupProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[bamboo_agent_core::tools::ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
    ) -> Result<bamboo_llm::LLMStream, bamboo_llm::LLMError> {
        self.0
            .lock()
            .unwrap()
            .push(messages.iter().map(|message| message.id.clone()).collect());
        CompletedTestProvider
            .chat_stream(messages, tools, max_output_tokens, model)
            .await
    }
}

struct PausedExactStartup {
    coordinator: Arc<ChildCompletionCoordinator>,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

#[async_trait]
impl SessionActivationSpawner for PausedExactStartup {
    async fn reserve_activation(
        &self,
        target: &str,
        generation: u64,
    ) -> Result<SessionActivationReserveOutcome, bamboo_domain::SessionActivationError> {
        self.coordinator
            .reserve_activation(target, generation)
            .await
    }

    async fn reserve_runtime_activation(
        &self,
        target: &str,
        startup: bamboo_domain::SessionRuntimeStartup,
    ) -> Result<SessionActivationReserveOutcome, bamboo_domain::SessionActivationError> {
        let result = self
            .coordinator
            .reserve_runtime_activation(target, startup)
            .await;
        self.entered.notify_one();
        self.release.notified().await;
        result
    }
}

fn fixture_exec_result(target: &str) -> BashCompletionInfo {
    BashCompletionInfo {
        session_id: target.into(),
        bash_id: "fixture-command".into(),
        command: String::new(),
        status: "completed".into(),
        exit_code: Some(0),
        output_tail: r#"{"status":"completed","exit_code":0,"output":"fixture"}"#.into(),
    }
}

async fn actor_exec_fixture() -> (
    tempfile::TempDir,
    Arc<bamboo_storage::SessionStoreV2>,
    Arc<dyn SessionInboxPort>,
    Arc<ChildCompletionCoordinator>,
    Arc<ExactStartupProvider>,
) {
    let (temp, store, inbox, coordinator, _, _) = completion_inbox_fixture().await;
    let mut coordinator = Arc::try_unwrap(coordinator).ok().unwrap();
    let router = coordinator.agent.activation_router().unwrap().clone();
    router.set_inbox(inbox.clone());
    let host = crate::SessionRepository::new(
        coordinator.sessions.clone(),
        store.clone(),
        coordinator.persistence.clone(),
    )
    .with_root_actor_directory(store.clone());
    coordinator.agent = Arc::new(coordinator.agent.with_execution_persistence(Arc::new(host)));
    let provider = Arc::new(ExactStartupProvider::default());
    let providers = HashMap::from([(
        "test".to_string(),
        provider.clone() as Arc<dyn bamboo_llm::LLMProvider>,
    )]);
    coordinator.config.write().await.provider = "test".into();
    coordinator.provider_registry = Arc::new(ProviderRegistry::new(providers, "test".into()));
    coordinator.provider_router = Arc::new(ProviderModelRouter::new(
        coordinator.provider_registry.clone(),
    ));
    coordinator.root_account_sink =
        Some(crate::events::AccountEventSink::new(temp.path().join("events")).unwrap());
    coordinator.set_root_tools(Arc::new(EmptyTools)).await;
    let coordinator = Arc::new(coordinator);
    router.set_spawner(coordinator.clone()).await;
    (temp, store, inbox, coordinator, provider)
}

async fn wait_for_actor_startup_to_settle(coordinator: &ChildCompletionCoordinator, target: &str) {
    let router = coordinator.agent.activation_router().unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        while router.has_activation_owner_or_reservation(target).await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn background_exec_owned_actor_calls_provider_only_after_exact_receipt() {
    use bamboo_domain::{is_matching_session_message, ActorActivationFinish};
    let (_temp, store, inbox, coordinator, provider) = actor_exec_fixture().await;
    let router = coordinator.agent.activation_router().unwrap();
    for case in [
        "producer",
        "recovery",
        "checkpoint-recovery",
        "checkpoint-superseded",
    ] {
        let mut root = Session::new(format!("exact-background-{case}"), "model");
        root.add_message(Message::user("prior transcript"));
        let info = fixture_exec_result(&root.id);
        let mut runtime = AgentRuntimeState::new("prior-background-run");
        runtime.status = AgentStatusState::Suspended;
        runtime.waiting_for_bash = Some(bamboo_domain::WaitingForBashState::for_bash(
            vec![info.bash_id.clone()],
            Utc::now(),
        ));
        write_runtime_state(&mut root, &runtime);
        let owner = BackgroundExecWaitOwner::capture(&root, &info.bash_id).unwrap();
        let mut envelope =
            shell_completion_envelope(&info, ShellCompletionKind::Exec, Some(&owner), None);
        root.metadata
            .insert("runtime.suspend_reason".into(), "waiting_for_bash".into());
        store.save_session(&root).await.unwrap();
        let mut prior = coordinator
            .agent
            .persistence()
            .bind_root_actor_execution(&root, &runtime.run_id)
            .await
            .unwrap()
            .unwrap();
        prior
            .directory
            .finish_activation(
                &prior.owner.fence,
                Utc::now(),
                ActorActivationFinish::Succeeded,
            )
            .await
            .unwrap();
        prior.disarm_abandonment();
        let mut events =
            ResumeExecutionPort::get_or_create_event_sender(coordinator.as_ref(), &root.id)
                .await
                .subscribe();

        match case {
            "producer" => {
                coordinator
                    .deliver_shell_completion_for_lifetime(
                        info,
                        ShellCompletionKind::Exec,
                        Some(root.created_at),
                    )
                    .await
            }
            "recovery" | "checkpoint-recovery" | "checkpoint-superseded" => {
                let receipt = inbox
                    .deliver_runtime_for_target(&envelope, root.created_at)
                    .await
                    .unwrap();
                inbox
                    .mark_message_activation_eligible(
                        &root.id,
                        &receipt,
                        SessionActivationPolicy::RespectSpecificWait,
                    )
                    .await
                    .unwrap();
                clear_completed_exec_wait(&coordinator.persistence, &root, &info.bash_id, &owner, |_| {})
                    .await
                    .unwrap()
                    .unwrap();
                if case != "recovery" {
                    let (_, ready) = prepare_session_inbox_activation(
                        &coordinator.persistence,
                        &root.id,
                        false,
                        Some(root.created_at),
                        false,
                    )
                    .await
                    .unwrap()
                    .unwrap();
                    assert!(ready);
                    let mut interrupted = coordinator
                        .agent
                        .persistence()
                        .bind_root_actor_execution(&root, "interrupted-exec-startup")
                        .await
                        .unwrap()
                        .unwrap();
                    let bound = store
                        .bind_root_actor_inbox(&interrupted.owner, inbox.clone())
                        .unwrap();
                    let claim = bound
                        .claim_root_input(
                            &root.id,
                            &interrupted.owner.fence.run_id,
                            Some(&receipt),
                            &bamboo_domain::SessionInboxConsumerId::new(),
                        )
                        .await
                        .unwrap()
                        .unwrap();
                    let mut checkpoint = store.load_session(&root.id).await.unwrap().unwrap();
                    checkpoint.add_message(envelope.to_provider_message().unwrap());
                    checkpoint
                        .session_inbox_admission_mut()
                        .record(receipt.id.clone(), receipt.generation);
                    let deadline = claim.lease.expires_at;
                    // The Root publisher runs after the canonical write and
                    // before ACK. Expire the Inbox lease at that boundary.
                    let error = store
                        .save_root_actor_input(
                            &interrupted.owner,
                            &checkpoint,
                            inbox.clone(),
                            &claim,
                            Arc::new(move |_| {
                                if let Ok(remaining) = (deadline - Utc::now()).to_std() {
                                    std::thread::sleep(remaining + Duration::from_millis(1));
                                }
                            }),
                        )
                        .await
                        .unwrap_err();
                    assert!(bamboo_domain::SessionInboxError::is_owned_lease_expired(&error));
                    assert!(!inbox.was_admitted(&root.id, &envelope.id).await.unwrap());
                    let mut saved = store.load_session(&root.id).await.unwrap().unwrap();
                    assert!(!saved.has_runtime_wait());
                    assert!(!owner.permits_completion(&saved, &info.bash_id));
                    assert!(is_matching_session_message(saved.messages.last().unwrap(), &envelope));
                    interrupted
                        .directory
                        .finish_activation(
                            &interrupted.owner.fence,
                            Utc::now(),
                            ActorActivationFinish::Failed,
                        )
                        .await
                        .unwrap();
                    interrupted.disarm_abandonment();
                    if case == "checkpoint-superseded" {
                        let mut successor = coordinator
                            .agent
                            .persistence()
                            .bind_root_actor_execution(&saved, "new-human-exec-task")
                            .await
                            .unwrap()
                            .unwrap();
                        let user = Message::user("New task after the interrupted checkpoint");
                        let mut runtime = read_runtime_state(&saved);
                        runtime.set_last_human_input(bamboo_domain::HumanInputMark::user(
                            user.created_at,
                        ));
                        write_runtime_state(&mut saved, &runtime);
                        saved.add_message(user);
                        store
                            .save_root_actor_runtime(&successor.owner, &saved, false, Arc::new(|_| {}))
                            .await
                            .unwrap();
                        successor
                            .directory
                            .finish_activation(
                                &successor.owner.fence,
                                Utc::now(),
                                ActorActivationFinish::Succeeded,
                            )
                            .await
                            .unwrap();
                        successor.disarm_abandonment();
                        assert!(inbox
                            .inspect_wake_readiness(&root.id, Utc::now())
                            .await
                            .unwrap()
                            .ready
                            .is_none());
                        router.reconcile_wake(&root.id, Utc::now()).await.unwrap();
                        wait_for_actor_startup_to_settle(&coordinator, &root.id).await;
                        assert!(!inbox.was_admitted(&root.id, &envelope.id).await.unwrap());
                        assert!(provider.0.lock().unwrap().is_empty());
                        continue;
                    }
                }
                let selected = inbox
                    .inspect_wake_readiness(&root.id, Utc::now())
                    .await
                    .unwrap()
                    .ready
                    .unwrap_or_else(|| panic!("{case} must retain the exact completion"))
                    .runtime_startup()
                    .unwrap();
                assert_eq!(selected.target_created_at, root.created_at);
                assert_eq!(selected.receipt, receipt);
                router.reconcile_wake(&root.id, Utc::now()).await.unwrap();
            }
            _ => unreachable!(),
        }
        wait_for_actor_startup_to_settle(&coordinator, &root.id).await;

        assert!(inbox.was_admitted(&root.id, &envelope.id).await.unwrap());
        let saved = store.load_session(&root.id).await.unwrap().unwrap();
        let message = saved
            .messages
            .iter()
            .find(|message| message.id == envelope.id.as_str())
            .unwrap();
        // Producer retries keep the stable ID while stamping the arrival time.
        envelope.created_at = message.created_at;
        assert!(is_matching_session_message(message, &envelope));
        let mut appended = 0;
        let mut saw_provider_token = false;
        while let Ok(event) = events.try_recv() {
            match event {
                AgentEvent::MessageAppended {
                    message_id,
                    session_id,
                    content,
                    ..
                } if message_id == message.id => {
                    assert!(
                        !saw_provider_token,
                        "{case}: input was announced after provider output"
                    );
                    assert_eq!(session_id, root.id);
                    assert_eq!(content, message.content);
                    appended += 1;
                }
                AgentEvent::Token { .. } => saw_provider_token = true,
                _ => {}
            }
        }
        assert_eq!(
            appended, 1,
            "{case}: the committed input must stream exactly once"
        );
        assert!(
            saw_provider_token,
            "{case}: provider output was missing from the stream"
        );
        {
            let mut calls = provider.0.lock().unwrap();
            assert_eq!(calls.len(), 1, "{case}: {:?}", saved.last_run_error());
            assert!(calls[0].iter().any(|id| id == envelope.id.as_str()));
            calls.clear();
        }

        coordinator
            .deliver_shell_completion_for_lifetime(
                fixture_exec_result(&root.id),
                ShellCompletionKind::Exec,
                Some(root.created_at),
            )
            .await;
        wait_for_actor_startup_to_settle(&coordinator, &root.id).await;
        while let Ok(event) = events.try_recv() {
            assert!(
                !matches!(event, AgentEvent::MessageAppended { message_id, .. } if message_id == message.id),
                "{case}: replay published the already committed input",
            );
        }
        assert!(provider.0.lock().unwrap().is_empty(), "{case}");
    }
}

#[tokio::test]
async fn background_exec_owned_actor_rejects_missing_stale_and_human_gated_startup() {
    use bamboo_domain::{
        ActorActivationFinish, SessionActivationPort, SessionInboxConsumerId, SessionInboxLeaseRequest,
        SessionRuntimeStartup,
    };
    let (_temp, store, inbox, coordinator, provider) = actor_exec_fixture().await;
    let router = coordinator.agent.activation_router().unwrap().clone();

    for case in [
        "missing",
        "coalesced-missing",
        "leased-other-run",
        "human-after-reserve",
        "foreign-lifetime",
    ] {
        let id = format!("exact-background-{case}");
        let info = fixture_exec_result(&id);
        let (mut root, _) = saved_exec_wait(&id, &info.bash_id);
        root.add_message(Message::user(
            "prior transcript must not start a model call",
        ));
        store.save_session(&root).await.unwrap();
        let mut actor = coordinator
            .agent
            .persistence()
            .bind_root_actor_execution(&root, "prior-exec-run")
            .await
            .unwrap()
            .unwrap();
        actor
            .directory
            .finish_activation(
                &actor.owner.fence,
                Utc::now(),
                ActorActivationFinish::Succeeded,
            )
            .await
            .unwrap();
        actor.disarm_abandonment();
        root = store.load_session(&root.id).await.unwrap().unwrap();
        let owner = BackgroundExecWaitOwner::capture(&root, &info.bash_id).unwrap();
        let mut events =
            ResumeExecutionPort::get_or_create_event_sender(coordinator.as_ref(), &root.id)
                .await
                .subscribe();
        let envelope =
            shell_completion_envelope(&info, ShellCompletionKind::Exec, Some(&owner), None);
        let delivery = inbox
            .deliver_runtime_for_target(&envelope, root.created_at)
            .await
            .unwrap();
        inbox
            .mark_message_activation_eligible(
                &root.id,
                &delivery,
                SessionActivationPolicy::RespectSpecificWait,
            )
            .await
            .unwrap();
        root = clear_completed_exec_wait(
            &coordinator.persistence,
            &root,
            &info.bash_id,
            &owner,
            |_| {},
        )
        .await
        .unwrap()
        .unwrap();
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        router
            .set_spawner(Arc::new(PausedExactStartup {
                coordinator: coordinator.clone(),
                entered: entered.clone(),
                release: release.clone(),
            }))
            .await;
        let mut startup = SessionRuntimeStartup {
            receipt: delivery.clone(),
            target_created_at: root.created_at,
        };
        if matches!(case, "missing" | "coalesced-missing") {
            startup.receipt.id = bamboo_domain::SessionMessageId::new();
        } else if case == "foreign-lifetime" {
            startup.target_created_at = root.created_at - chrono::Duration::seconds(1);
        }
        let previous = if case == "coalesced-missing" {
            Some(
                router
                    .register_session_run(&root, "earlier-logical-owner")
                    .await
                    .unwrap(),
            )
        } else {
            None
        };
        let target = root.id.clone();
        let act = router.clone();
        let activating = tokio::spawn(async move {
            let outcome = act.request_runtime_startup(&target, startup).await.unwrap();
            if let Some(previous) = previous {
                assert_eq!(
                    outcome,
                    bamboo_domain::SessionActivationDisposition::ActiveNotified
                );
                previous.finish(0).await.unwrap().unwrap()
            } else {
                outcome
            }
        });
        tokio::time::timeout(Duration::from_secs(8), entered.notified())
            .await
            .unwrap();
        match case {
            "leased-other-run" => {
                let lease = SessionInboxLeaseRequest {
                    consumer: SessionInboxConsumerId::new(),
                    now: Utc::now(),
                    duration: chrono::Duration::seconds(15),
                };
                let selected = inbox
                    .claim_owned_receipt(&root.id, &delivery, Some("another-run"), &lease)
                    .await
                    .unwrap();
                assert!(selected.is_some());
            }
            "human-after-reserve" => {
                let mut latest = store.load_session(&root.id).await.unwrap().unwrap();
                latest.pending_question = Some(bamboo_domain::PendingQuestion {
                    tool_call_id: "latest-human-interaction".into(),
                    tool_name: "AskUserQuestion".into(),
                    question: "Choose whether to continue".into(),
                    options: vec!["Continue".into(), "Stop".into()],
                    allow_custom: false,
                    source: Default::default(),
                });
                store.save_session(&latest).await.unwrap();
            }
            _ => {}
        }
        release.notify_one();
        let disposition = activating.await.unwrap();
        assert_eq!(
            disposition,
            if matches!(case, "missing" | "coalesced-missing" | "foreign-lifetime") {
                bamboo_domain::SessionActivationDisposition::ActivationCoalesced
            } else {
                bamboo_domain::SessionActivationDisposition::ActivationReserved
            },
            "{case}"
        );
        wait_for_actor_startup_to_settle(&coordinator, &root.id).await;
        assert!(provider.0.lock().unwrap().is_empty(), "{case}");
        while let Ok(event) = events.try_recv() {
            assert!(
                !matches!(event, AgentEvent::MessageAppended { message_id, .. } if message_id == envelope.id.as_str()),
                "{case}: rejected input was published",
            );
        }
        assert!(
            !inbox.was_admitted(&root.id, &envelope.id).await.unwrap(),
            "{case}"
        );
        let saved = store.load_session(&root.id).await.unwrap().unwrap();
        assert_eq!(saved.messages.len(), 1, "{case}");
        assert_eq!(saved.has_pending_question(), case == "human-after-reserve");
    }
}

#[tokio::test]
async fn background_exec_owned_actor_preserves_existing_runtime_waits() {
    use bamboo_domain::{
        PlanModeState, PlanModeStatus, SessionActivationDisposition, SessionActivationPort,
        SessionRuntimeStartup, SuspensionState,
    };

    let (_temp, store, inbox, coordinator, provider) = actor_exec_fixture().await;
    let router = coordinator.agent.activation_router().unwrap();
    for case in ["legacy-reason", "structured-suspension", "plan-approval"] {
        let mut root = Session::new(format!("background-gate-{case}"), "model");
        root.add_message(Message::user("prior transcript"));
        let mut runtime = AgentRuntimeState::new("previous-run");
        match case {
            "legacy-reason" => {
                runtime.status = AgentStatusState::Suspended;
                root.metadata.insert(
                    "runtime.suspend_reason".into(),
                    "awaiting_parent_approval".into(),
                );
            }
            "structured-suspension" => {
                runtime.status = AgentStatusState::Suspended;
                runtime.suspension = Some(SuspensionState {
                    reason: "unrelated-runtime-hook".into(),
                    suspended_at: Utc::now(),
                    resumable: false,
                    hook_point: None,
                });
            }
            "plan-approval" => {
                runtime.plan_mode = Some(PlanModeState {
                    entered_at: Utc::now(),
                    pre_permission_mode: "default".into(),
                    plan_file_path: None,
                    status: PlanModeStatus::AwaitingApproval,
                });
            }
            _ => unreachable!(),
        }
        write_runtime_state(&mut root, &runtime);
        store.save_session(&root).await.unwrap();
        let before = store.load_session(&root.id).await.unwrap().unwrap();
        assert!(before.has_runtime_wait(), "{case}");
        let envelope = shell_completion_envelope(
            &fixture_exec_result(&root.id),
            ShellCompletionKind::Exec,
            None,
            None,
        );
        let receipt = inbox
            .deliver_runtime_for_target(&envelope, root.created_at)
            .await
            .unwrap();
        inbox
            .mark_message_activation_eligible(
                &root.id,
                &receipt,
                SessionActivationPolicy::RespectSpecificWait,
            )
            .await
            .unwrap();

        assert_eq!(
            router
                .request_runtime_startup(
                    &root.id,
                    SessionRuntimeStartup {
                        receipt,
                        target_created_at: root.created_at,
                    }
                )
                .await
                .unwrap(),
            SessionActivationDisposition::ActivationCoalesced,
            "{case}",
        );
        assert!(!router.has_activation_owner_or_reservation(&root.id).await);
        let latest = store.load_session(&root.id).await.unwrap().unwrap();
        assert_eq!(
            read_runtime_state(&latest),
            read_runtime_state(&before),
            "{case}"
        );
        assert_eq!(
            latest.metadata.get("runtime.suspend_reason"),
            before.metadata.get("runtime.suspend_reason"),
            "{case}",
        );
        assert_eq!(latest.messages.len(), 1, "{case}");
        assert!(!inbox.was_admitted(&root.id, &envelope.id).await.unwrap());
    }
    assert!(provider.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn background_exec_owned_actor_cannot_pre_admit_managed_work_input() {
    use bamboo_domain::{
        ActorActivationFinish, SessionActivationDisposition, SessionActivationPort,
        SessionRuntimeStartup,
    };

    let (_temp, store, inbox, coordinator, provider) = actor_exec_fixture().await;
    let router = coordinator.agent.activation_router().unwrap();
    let mut root = Session::new("managed-work-background-fixture", "model");
    root.add_message(Message::user("prior transcript"));
    root.metadata.insert(
        crate::ticket_runtime::TICKET_DISPATCH_KEY.into(),
        "{}".into(),
    );
    let mut state = AgentRuntimeState::new("prior-work-run");
    state.status = AgentStatusState::Initializing;
    write_runtime_state(&mut root, &state);
    store.save_session(&root).await.unwrap();
    let envelope = shell_completion_envelope(
        &fixture_exec_result(&root.id),
        ShellCompletionKind::Exec,
        None,
        None,
    );
    let receipt = inbox
        .deliver_runtime_for_target(&envelope, root.created_at)
        .await
        .unwrap();
    inbox
        .mark_message_activation_eligible(
            &root.id,
            &receipt,
            SessionActivationPolicy::RespectSpecificWait,
        )
        .await
        .unwrap();
    let startup = SessionRuntimeStartup {
        receipt,
        target_created_at: root.created_at,
    };
    assert_eq!(
        router
            .request_runtime_startup(&root.id, startup.clone())
            .await
            .unwrap(),
        SessionActivationDisposition::ActivationCoalesced,
    );
    let mut latest = store.load_session(&root.id).await.unwrap().unwrap();
    assert!(crate::ticket_runtime::is_managed_work_root(&latest));
    assert!(!latest.has_runtime_wait());
    assert_eq!(
        read_runtime_state(&latest).status,
        AgentStatusState::Initializing
    );

    // The exact persistence path also enforces the canonical Work identity
    // before claim, even if a caller reaches it with a bound Root Actor.
    let run_id = "managed-work-actor-fixture";
    let mut binding = coordinator
        .agent
        .persistence()
        .bind_root_actor_execution(&latest, run_id)
        .await
        .unwrap()
        .unwrap();
    assert!(binding
        .persistence
        .admit_root_runtime_startup(&mut latest, inbox.clone(), &startup, run_id,)
        .await
        .is_err());
    binding
        .directory
        .finish_activation(
            &binding.owner.fence,
            Utc::now(),
            ActorActivationFinish::Cancelled,
        )
        .await
        .unwrap();
    binding.disarm_abandonment();

    assert!(!inbox.was_admitted(&root.id, &envelope.id).await.unwrap());
    assert!(provider.0.lock().unwrap().is_empty());
    let saved = store.load_session(&root.id).await.unwrap().unwrap();
    assert_eq!(saved.messages.len(), 1);
}

#[tokio::test]
async fn coalesced_background_startup_never_substitutes_an_earlier_ready_input() {
    use bamboo_domain::{
        ActorActivationFinish, SessionActivationDisposition, SessionInboxConsumerId,
        SessionInboxLeaseRequest,
    };

    let (_temp, store, inbox, coordinator, provider) = actor_exec_fixture().await;
    let router = coordinator.agent.activation_router().unwrap();
    let id = "coalesced-background-selection";
    let info = fixture_exec_result(id);
    let (mut root, _) = saved_exec_wait(id, &info.bash_id);
    root.add_message(Message::user("prior transcript"));
    let wait_owner = BackgroundExecWaitOwner::capture(&root, &info.bash_id).unwrap();
    store.save_session(&root).await.unwrap();

    let prior_run = "prior-owner-before-producer-notification";
    let mut actor = coordinator
        .agent
        .persistence()
        .bind_root_actor_execution(&root, prior_run)
        .await
        .unwrap()
        .unwrap();
    actor
        .directory
        .finish_activation(
            &actor.owner.fence,
            Utc::now(),
            ActorActivationFinish::Succeeded,
        )
        .await
        .unwrap();
    actor.disarm_abandonment();
    let owner = router.register_session_run(&root, prior_run).await.unwrap();

    let human = bamboo_domain::SessionMessageEnvelope::user_input(&root.id, "Earlier ready input");
    inbox
        .deliver_with_activation_intent(
            &human,
            SessionActivationPolicy::InterruptSpecificWait,
            None,
        )
        .await
        .unwrap();
    let runtime =
        shell_completion_envelope(&info, ShellCompletionKind::Exec, Some(&wait_owner), None);
    let selected = inbox
        .deliver_runtime_for_target(&runtime, root.created_at)
        .await
        .unwrap();
    inbox
        .mark_message_activation_eligible(
            &root.id,
            &selected,
            SessionActivationPolicy::RespectSpecificWait,
        )
        .await
        .unwrap();
    clear_completed_exec_wait(
        &coordinator.persistence,
        &root,
        &info.bash_id,
        &wait_owner,
        |_| {},
    )
    .await
    .unwrap()
    .unwrap();
    let now = Utc::now();
    let lease = SessionInboxLeaseRequest {
        consumer: SessionInboxConsumerId::new(),
        now,
        duration: chrono::Duration::seconds(60),
    };
    assert!(inbox
        .claim_owned_receipt(&root.id, &selected, Some("other-consumer"), &lease)
        .await
        .unwrap()
        .is_some());
    assert_eq!(
        inbox.inspect(&root.id).await.unwrap().activation_generation,
        selected.generation,
    );
    assert_eq!(
        inbox
            .inspect_wake_readiness(&root.id, now)
            .await
            .unwrap()
            .ready
            .unwrap()
            .id,
        human.id,
    );

    // Both permissions are durable, but neither producer signaled the Router.
    // Terminal handoff must keep the highest generation bound to its own input.
    assert_eq!(
        owner.finish(0).await.unwrap(),
        Some(SessionActivationDisposition::ActivationReserved)
    );
    wait_for_actor_startup_to_settle(&coordinator, &root.id).await;
    assert!(provider.0.lock().unwrap().is_empty());
    assert!(!inbox.was_admitted(&root.id, &human.id).await.unwrap());
    assert!(!inbox.was_admitted(&root.id, &runtime.id).await.unwrap());
    let saved = store.load_session(&root.id).await.unwrap().unwrap();
    assert_eq!(saved.messages.len(), 1);

    // An independent reconcile still selects the ready Human input.
    router.reconcile_wake(&root.id, Utc::now()).await.unwrap();
    wait_for_actor_startup_to_settle(&coordinator, &root.id).await;
    assert!(inbox.was_admitted(&root.id, &human.id).await.unwrap());
    assert!(!inbox.was_admitted(&root.id, &runtime.id).await.unwrap());
    let calls = provider.0.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert!(calls[0].iter().any(|id| id == human.id.as_str()));
}

#[tokio::test]
async fn background_exec_owned_actor_preserves_native_human_receipt_selection() {
    use bamboo_domain::{ActorActivationFinish, SessionRuntimeStartup};
    let (_temp, store, inbox, coordinator, _) = actor_exec_fixture().await;
    let mut root = Session::new("exact-native-and-runtime", "model");
    store.save_session(&root).await.unwrap();
    let runtime = shell_completion_envelope(
        &fixture_exec_result(&root.id),
        ShellCompletionKind::Exec,
        None,
        None,
    );
    let deferred = inbox
        .deliver_runtime_for_target(&runtime, root.created_at)
        .await
        .unwrap();
    inbox
        .mark_message_activation_eligible(
            &root.id,
            &deferred,
            SessionActivationPolicy::RespectSpecificWait,
        )
        .await
        .unwrap();
    let human = bamboo_domain::SessionMessageEnvelope::user_input(&root.id, "Selected Human input");
    let selected = inbox
        .deliver_with_activation_intent(
            &human,
            SessionActivationPolicy::InterruptSpecificWait,
            None,
        )
        .await
        .unwrap();
    let mut binding = coordinator
        .agent
        .persistence()
        .bind_root_actor_execution(&root, "native-selection-run")
        .await
        .unwrap()
        .unwrap();

    let startup = SessionRuntimeStartup {
        receipt: deferred,
        target_created_at: binding.owner.created_at,
    };
    assert!(binding
        .persistence
        .admit_root_runtime_startup(&mut root, inbox.clone(), &startup, "other-run")
        .await
        .is_err());
    assert!(!inbox.was_admitted(&root.id, &runtime.id).await.unwrap());

    let exact = binding
        .persistence
        .bind_root_inbox_receipt(selected)
        .unwrap();
    assert!(exact
        .admit_root_runtime_startup(&mut root, inbox.clone(), &startup, "native-selection-run")
        .await
        .is_err());
    let admission = exact
        .admit_root_inbox(&mut root, inbox.clone(), Some("native-selection-run"))
        .await
        .unwrap()
        .unwrap();
    assert!(admission.admission_error.is_none(), "{admission:?}");
    assert_eq!(admission.merged, 1);
    assert!(inbox.was_admitted(&root.id, &human.id).await.unwrap());
    assert!(!inbox.was_admitted(&root.id, &runtime.id).await.unwrap());
    binding
        .directory
        .finish_activation(
            &binding.owner.fence,
            Utc::now(),
            ActorActivationFinish::Succeeded,
        )
        .await
        .unwrap();
    binding.disarm_abandonment();
}

fn saved_child_suspension_without_wait(id: &str, hook_point: Option<&str>) -> Session {
    let mut session = Session::new(id, "model");
    session.title_generated = true;
    session.add_message(Message::user("Follow up on the delegated work."));
    session.add_message(Message::assistant("I am waiting for the child session.", None));
    let suspended_at = Utc::now() - chrono::Duration::minutes(2);
    let mut state = AgentRuntimeState::new(format!("prior-{id}"));
    state.status = AgentStatusState::Suspended;
    state.suspension = hook_point.map(|hook_point| SuspensionState {
        reason: "waiting_for_children".into(),
        suspended_at,
        resumable: true,
        hook_point: Some(hook_point.into()),
    });
    write_runtime_state(&mut session, &state);
    session.set_last_run_status("suspended");
    session
        .metadata
        .insert("runtime.suspend_reason".into(), "waiting_for_children".into());
    session.updated_at = suspended_at;
    session
}

#[tokio::test]
async fn watchdog_recovers_missing_child_wait_on_owned_root() {
    use bamboo_domain::{ActorActivationFinish, ChildWaitExpiry, CommittedChildWaitExpiry};

    let (_temp, store, inbox, coordinator, provider) = actor_exec_fixture().await;
    let cases = [
        ("after-tool", Some("AfterToolExecution")),
        ("after-child", Some("ChildCompletion")),
        ("legacy-reason", None),
    ];
    for (index, (name, hook_point)) in cases.into_iter().enumerate() {
        let mut root = saved_child_suspension_without_wait(&format!("missing-child-wait-{name}"), hook_point);
        let state = read_runtime_state(&root);
        if name == "after-child" {
            // The ordinary runner can reuse the same runtime ID in a later
            // suspension. Model the retained disposition of an earlier wait.
            let old_wait = WaitingForChildrenState::for_children(
                vec!["prior-child".into()],
                ChildWaitPolicy::All,
                Utc::now() - chrono::Duration::hours(7),
            );
            let old_expiry = ChildWaitExpiry::observe(&root, &state, "prior-actor".into(), old_wait).unwrap();
            let old_input = old_expiry.envelope(&root.id).unwrap();
            let receipt = bamboo_domain::SessionInboxReceipt { id: old_input.id.clone(), generation: 1 };
            root.metadata.insert(bamboo_domain::CHILD_WAIT_EXPIRY_RECEIPT_KEY.into(),
                serde_json::to_string(&CommittedChildWaitExpiry::new(old_expiry, &receipt)).unwrap());
            assert!(CommittedChildWaitExpiry::from_session(&root).is_some());
            assert!(!CommittedChildWaitExpiry::matches_input(&root, &old_input, receipt.generation));
        }
        store.save_session(&root).await.unwrap();
        if hook_point.is_some() {
            let mut prior = coordinator
                .agent
                .persistence()
                .bind_root_actor_execution(&root, &state.run_id)
                .await
                .unwrap()
                .unwrap();
            prior
                .directory
                .finish_activation(&prior.owner.fence, Utc::now(), ActorActivationFinish::Succeeded)
                .await
                .unwrap();
            prior.disarm_abandonment();
        }
        let child_id = format!("{name}-child");
        let mut child = Session::new_child(&child_id, &root.id, "model", "Child");
        child.set_last_run_status("skipped");
        store.save_session(&child).await.unwrap();
        let mut events = coordinator.get_or_create_event_sender(&root.id).await.subscribe();

        coordinator.sweep_child_waits(&mut HashMap::new()).await;
        let saved = store.load_session(&root.id).await.unwrap().unwrap();
        let mut notices = saved.messages.iter().filter(|message| {
            message.content.contains("saved child wait is missing")
        });
        let notice = notices.next().unwrap_or_else(|| {
            panic!("the watchdog persists an outcome-unknown continuation for {name}")
        });
        assert!(notices.next().is_none());
        assert_eq!(saved.created_at, root.created_at);
        assert!(!saved.metadata.contains_key("runtime.suspend_reason"));
        assert!(CommittedChildWaitExpiry::from_session(&saved).is_none());
        assert!(read_runtime_state(&saved).waiting_for_children.is_none());
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                if matches!(events.recv().await.unwrap(), AgentEvent::Token { content } if content == "done") {
                    break;
                }
            }
        })
        .await
        .expect("the original Root continues through its actual owned provider");
        wait_for_actor_startup_to_settle(&coordinator, &root.id).await;

        coordinator.sweep_child_waits(&mut HashMap::new()).await;
        {
            let calls = provider.0.lock().unwrap();
            assert_eq!(calls.len(), index + 1);
            assert!(calls[index].contains(&notice.id));
        }
        let saved_child = store.load_session(&child_id).await.unwrap().unwrap();
        assert_eq!(saved_child.last_run_status().as_deref(), Some("skipped"));
        assert!(saved_child.messages.is_empty());
        assert_eq!(inbox.inspect(&root.id).await.unwrap().pending, 0);
    }
}

#[tokio::test]
async fn watchdog_leaves_fresh_and_gated_missing_child_waits_suspended() {
    let (_temp, store, _, coordinator, provider) = actor_exec_fixture().await;
    for reason in ["fresh", "nonresumable", "different-hook", "awaiting-user"] {
        let mut root = saved_child_suspension_without_wait(reason, Some("AfterToolExecution"));
        let mut state = read_runtime_state(&root);
        let suspension = state.suspension.as_mut().unwrap();
        match reason {
            "fresh" => suspension.suspended_at = Utc::now(),
            "nonresumable" => suspension.resumable = false,
            "different-hook" => suspension.hook_point = Some("BeforeRound".into()),
            "awaiting-user" => root.set_pending_question(
                "question".into(),
                "AskUserQuestion".into(),
                "What should happen next?".into(),
                Vec::new(),
                true,
            ),
            _ => unreachable!(),
        }
        write_runtime_state(&mut root, &state);
        store.save_session(&root).await.unwrap();

        coordinator.sweep_one_suspended_session(&root.id, None).await;
        let saved = store.load_session(&root.id).await.unwrap().unwrap();
        assert_eq!(saved.last_run_status().as_deref(), Some("suspended"), "{reason}");
        assert_eq!(saved.messages.len(), root.messages.len(), "{reason}");
        assert_eq!(read_runtime_state(&saved).suspension, state.suspension, "{reason}");
    }
    assert!(provider.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn watchdog_expires_an_armed_wait_owned_by_the_saved_root_actor() {
    use bamboo_domain::{ActorActivationFinish, CommittedChildWaitExpiry};

    let (_temp, store, inbox, coordinator, provider) = actor_exec_fixture().await;
    for superseded in [false, true] {
        let mut root = Session::new(format!("ordinary-armed-expiry-{superseded}"), "model");
        root.title_generated = true;
        root.add_message(Message::user("Follow up on the delegated work."));
        root.add_message(Message::assistant("I am waiting for the child session.", None));
        store.save_session(&root).await.unwrap();

        let child_id = format!("persisted-child-{superseded}");
        let mut child = Session::new_child(&child_id, &root.id, "model", "Child");
        child.set_last_run_status("running");
        store.save_session(&child).await.unwrap();
        let actor_run = uuid::Uuid::new_v4().to_string();
        let mut prior = coordinator.agent.persistence()
            .bind_root_actor_execution(&root, &actor_run).await.unwrap().unwrap();
        let mut runtime = AgentRuntimeState::new(&root.id);
        let wait = WaitingForChildrenState::for_children(vec![child_id.clone()], ChildWaitPolicy::All,
            Utc::now() - chrono::Duration::hours(7));
        runtime.status = AgentStatusState::Suspended;
        runtime.suspension = Some(SuspensionState {
            reason: "waiting_for_children".into(),
            suspended_at: wait.registered_at,
            resumable: true,
            hook_point: Some("AfterToolExecution".into()),
        });
        runtime.waiting_for_children = Some(wait.clone());
        write_runtime_state(&mut root, &runtime);
        root.set_last_run_status("suspended");
        root.metadata.insert("runtime.suspend_reason".into(), "waiting_for_children".into());
        prior.persistence.save_runtime_session(&mut root).await.unwrap();
        prior.directory.finish_root_activation_observed(
            &prior.owner, Utc::now(), ActorActivationFinish::Succeeded, None,
        ).await.unwrap();
        prior.disarm_abandonment();
        root = store.load_session(&root.id).await.unwrap().unwrap();
        assert_eq!(prior.owner.fence.run_id, actor_run);
        assert_ne!(actor_run, runtime.run_id);
        assert!(bamboo_storage::SessionStoreV2::root_runtime_matches_activation(&root, &prior.owner.fence).unwrap());

        if superseded {
            // A later Actor with the old logic's matching runtime ID
            // never persisted this suspension.
            let mut later = coordinator.agent.persistence()
                .bind_root_actor_execution(&root, &runtime.run_id).await.unwrap().unwrap();
            later.directory.finish_activation(&later.owner.fence, Utc::now(), ActorActivationFinish::Succeeded)
                .await.unwrap();
            later.disarm_abandonment();
        }

        let mut events = coordinator.get_or_create_event_sender(&root.id).await.subscribe();
        coordinator.sweep_one_suspended_session(&root.id, None).await;
        let saved = store.load_session(&root.id).await.unwrap().unwrap();
        if superseded {
            assert_eq!(read_runtime_state(&saved).waiting_for_children, Some(wait));
            assert!(CommittedChildWaitExpiry::from_session(&saved).is_none());
            assert_eq!(inbox.inspect(&root.id).await.unwrap().pending, 0);
            assert_eq!(provider.0.lock().unwrap().len(), 1);
            continue;
        }
        let committed = CommittedChildWaitExpiry::from_session(&saved)
            .expect("the Actor owning this armed wait authorizes its expiry");
        assert_eq!(committed.expiry.actor_activation_id, prior.owner.fence.activation_id);
        assert!(read_runtime_state(&saved).waiting_for_children.is_none());
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                if matches!(events.recv().await.unwrap(), AgentEvent::Token { content } if content == "done") {
                    break;
                }
            }
        }).await.expect("the ordinary Root continues through the owned provider");
        wait_for_actor_startup_to_settle(&coordinator, &root.id).await;
        coordinator.sweep_child_waits(&mut HashMap::new()).await;
        {
            let calls = provider.0.lock().unwrap();
            assert_eq!(calls.len(), 1);
            assert!(calls[0].iter().any(|id| id == committed.receipt().id.as_str()));
        }
        let saved_child = store.load_session(&child_id).await.unwrap().unwrap();
        assert_eq!(saved_child.last_run_status().as_deref(), Some("running"));
        assert!(saved_child.messages.is_empty());
        assert_eq!(inbox.inspect(&root.id).await.unwrap().pending, 0);
    }
}

#[tokio::test]
async fn owned_child_wait_expiry_survives_commit_before_activation() {
    use bamboo_domain::{
        ActorActivationFinish, ChildWaitExpiry, CommittedChildWaitExpiry, PlanModeState,
        PlanModeStatus, SuspensionState,
    };

    let (temp, store, inbox, coordinator, provider) = actor_exec_fixture().await;
    for case in [
        "committed",
        "promoted_stale",
        "promoted_malformed",
        "changed_wait",
        "live_actor",
        "changed_attempt",
        "failed_actor",
        "cancelled_actor",
        "missing_receipt",
        "removed_receipt",
        "wrong_generation",
        "wrong_record",
        "wrong_envelope",
        "human_gate",
        "legacy_hook_gate",
        "structured_hook_gate",
        "plan_gate",
        "managed_work",
    ] {
        let promoted_case = matches!(case, "promoted_stale" | "promoted_malformed");
        let should_commit = case == "committed" || promoted_case;
        let now = Utc::now();
        let mut root = Session::new(format!("expired-wait-{case}"), "model");
        root.add_message(Message::user("prior transcript"));
        root.set_last_run_status("suspended");
        let mut runtime = AgentRuntimeState::new(format!("prior-{case}"));
        let wait = WaitingForChildrenState::for_children(
            vec![format!("still-running-{case}")],
            ChildWaitPolicy::All,
            now - chrono::Duration::hours(7),
        );
        runtime.status = AgentStatusState::Suspended;
        if case == "committed" {
            runtime.suspension = Some(SuspensionState {
                reason: "waiting_for_children".into(),
                suspended_at: wait.registered_at,
                resumable: true,
                hook_point: None,
            });
        }
        let mut recorded_wait = wait.clone();
        if case == "changed_wait" {
            recorded_wait.child_session_ids.push("new-child".into());
        }
        runtime.waiting_for_children = Some(recorded_wait.clone());
        write_runtime_state(&mut root, &runtime);
        root.metadata.insert(
            "runtime.suspend_reason".into(),
            "waiting_for_children".into(),
        );
        store.save_session(&root).await.unwrap();
        let child_id = format!("still-running-{case}");
        let mut child = Session::new_child(&child_id, &root.id, "model", "Child");
        child.set_last_run_status("running");
        store.save_session(&child).await.unwrap();
        let main = store
            .sessions_root_dir()
            .join(&root.id)
            .join("session.json");

        let mut prior = coordinator
            .agent
            .persistence()
            .bind_root_actor_execution(&root, &runtime.run_id)
            .await
            .unwrap()
            .unwrap();
        if case != "live_actor" {
            let finish = match case {
                "failed_actor" => ActorActivationFinish::Failed,
                "cancelled_actor" => ActorActivationFinish::Cancelled,
                _ => ActorActivationFinish::Succeeded,
            };
            prior
                .directory
                .finish_activation(&prior.owner.fence, Utc::now(), finish)
                .await
                .unwrap();
            prior.disarm_abandonment();
        }
        let observed = store
            .observe_root_child_wait_expiry_activation(&root, &runtime.run_id)
            .await
            .unwrap();
        assert_eq!(
            observed.as_deref(),
            match case {
                "live_actor" | "failed_actor" | "cancelled_actor" => None,
                _ => Some(prior.owner.fence.activation_id.as_str()),
            },
            "{case}",
        );
        let activation_id = if case == "changed_attempt" {
            "older-attempt".into()
        } else {
            prior.owner.fence.activation_id.clone()
        };
        let expiry =
            ChildWaitExpiry::observe(&root, &runtime, activation_id, wait.clone()).unwrap();
        let envelope = expiry.envelope(&root.id).unwrap();
        let mut receipt = if case == "missing_receipt" {
            bamboo_domain::SessionInboxReceipt {
                id: envelope.id.clone(),
                generation: 1,
            }
        } else {
            let receipt = inbox
                .deliver_runtime_for_target(&envelope, root.created_at)
                .await
                .unwrap();
            inbox
                .mark_activation_eligible(
                    &root.id,
                    receipt.generation,
                    SessionActivationPolicy::RespectSpecificWait,
                )
                .await
                .unwrap();
            receipt
        };
        assert!(inbox
            .inspect_wake_readiness(&root.id, now)
            .await
            .unwrap()
            .ready
            .is_none());
        assert!(
            inbox
                .claim_for_turn(&root.id, 1, None)
                .await
                .unwrap()
                .is_empty(),
            "{case}: a generic legacy prefix consumed the private expiry",
        );
        if case == "committed" {
            // Before the wait commits, retrying the producer recovers the same
            // receipt without granting generic wake or inserting history.
            let retry = inbox
                .deliver_runtime_for_target(&envelope, root.created_at)
                .await
                .unwrap();
            assert_eq!(retry, receipt);
            assert!(provider.0.lock().unwrap().is_empty());
        }
        if case == "wrong_generation" {
            receipt.generation += 1;
        }
        if matches!(case, "removed_receipt" | "wrong_record" | "wrong_envelope") {
            let mut rows = tokio::fs::read_dir(main.parent().unwrap().join("inbox/new"))
                .await
                .unwrap();
            let path = rows.next_entry().await.unwrap().unwrap().path();
            if case == "removed_receipt" {
                tokio::fs::remove_file(path).await.unwrap();
            } else {
                let bytes = tokio::fs::read(&path).await.unwrap();
                let mut row: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                if case == "wrong_envelope" {
                    row["body"]["created_at"] = serde_json::json!(Utc::now());
                } else {
                    row["from"]["role"] = serde_json::json!("unexpected-transport-metadata");
                }
                tokio::fs::write(path, serde_json::to_vec(&row).unwrap())
                    .await
                    .unwrap();
            }
        }
        if matches!(
            case,
            "human_gate"
                | "legacy_hook_gate"
                | "structured_hook_gate"
                | "plan_gate"
                | "managed_work"
        ) {
            let mut latest = store.load_session(&root.id).await.unwrap().unwrap();
            let mut current = read_runtime_state(&latest);
            match case {
                "human_gate" => {
                    latest.pending_question = Some(bamboo_domain::PendingQuestion {
                        tool_call_id: "later-human-question".into(),
                        tool_name: "AskUserQuestion".into(),
                        question: "Choose whether to continue".into(),
                        options: vec!["Continue".into(), "Stop".into()],
                        allow_custom: false,
                        source: Default::default(),
                    });
                }
                "legacy_hook_gate" => {
                    latest
                        .metadata
                        .insert("runtime.suspend_reason".into(), "hook_suspended".into());
                }
                "structured_hook_gate" => {
                    current.suspension = Some(SuspensionState {
                        reason: "hook_suspended".into(),
                        suspended_at: now,
                        resumable: false,
                        hook_point: None,
                    });
                }
                "plan_gate" => {
                    current.plan_mode = Some(PlanModeState {
                        entered_at: now,
                        pre_permission_mode: "default".into(),
                        plan_file_path: None,
                        status: PlanModeStatus::AwaitingApproval,
                    });
                }
                "managed_work" => {
                    latest.metadata.insert(
                        crate::ticket_runtime::TICKET_DISPATCH_KEY.into(),
                        "{}".into(),
                    );
                }
                _ => unreachable!(),
            }
            write_runtime_state(&mut latest, &current);
            store.save_session(&latest).await.unwrap();
        }
        let prior_history = tokio::fs::read(&main).await.unwrap();
        let committed = CommittedChildWaitExpiry::new(expiry, &receipt);
        assert_eq!(
            store
                .expire_root_child_wait_control_plane(
                    &root,
                    &committed,
                    inbox.as_ref(),
                    now,
                    Arc::new(|_| {})
                )
                .await
                .unwrap(),
            should_commit,
            "{case}",
        );
        assert_eq!(tokio::fs::read(&main).await.unwrap(), prior_history);

        let reopened = bamboo_storage::SessionStoreV2::new(temp.path().into())
            .await
            .unwrap();
        let control = reopened
            .load_runtime_control_plane(&root.id)
            .await
            .unwrap()
            .unwrap();
        if !should_commit {
            assert_eq!(
                read_runtime_state(&control).waiting_for_children,
                Some(recorded_wait)
            );
            assert!(CommittedChildWaitExpiry::from_session(&control).is_none());
            match case {
                "human_gate" => {
                    let full = reopened.load_session(&root.id).await.unwrap().unwrap();
                    assert!(full.has_pending_question());
                }
                "legacy_hook_gate" => {
                    assert_eq!(
                        control
                            .metadata
                            .get("runtime.suspend_reason")
                            .map(String::as_str),
                        Some("hook_suspended"),
                    );
                }
                "structured_hook_gate" => {
                    assert_eq!(
                        read_runtime_state(&control).suspension.unwrap().reason,
                        "hook_suspended",
                    );
                }
                "plan_gate" => {
                    assert_eq!(
                        read_runtime_state(&control).plan_mode.unwrap().status,
                        PlanModeStatus::AwaitingApproval,
                    );
                }
                _ => {}
            }
            assert!(inbox
                .inspect_wake_readiness(&root.id, now)
                .await
                .unwrap()
                .ready
                .is_none());
            continue;
        }

        assert!(read_runtime_state(&control).waiting_for_children.is_none());
        assert_eq!(
            CommittedChildWaitExpiry::from_session(&control),
            Some(committed)
        );
        assert!(inbox
            .inspect_wake_readiness(&root.id, now)
            .await
            .unwrap()
            .ready
            .is_none());
        if promoted_case {
            let calls = provider.0.lock().unwrap().len();
            inbox
                .mark_message_activation_eligible(
                    &root.id,
                    &receipt,
                    SessionActivationPolicy::RespectSpecificWait,
                )
                .await
                .unwrap();
            assert_eq!(
                inbox
                    .inspect_runtime_startup(&root.id, receipt.generation)
                    .await
                    .unwrap(),
                Some(bamboo_domain::SessionRuntimeStartup {
                    receipt: receipt.clone(),
                    target_created_at: root.created_at,
                }),
                "{case}",
            );

            if case == "promoted_stale" {
                let mut latest = store.load_session(&root.id).await.unwrap().unwrap();
                let mut current = read_runtime_state(&latest);
                current.run_id = "newer-suspended-run".into();
                write_runtime_state(&mut latest, &current);
                store.save_runtime_state(&latest).await.unwrap();
                let latest = store
                    .load_runtime_control_plane(&root.id)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(read_runtime_state(&latest).run_id, current.run_id);
                assert!(read_runtime_state(&latest).waiting_for_children.is_none());
            } else {
                let mut rows = tokio::fs::read_dir(main.parent().unwrap().join("inbox/new"))
                    .await
                    .unwrap();
                let path = rows.next_entry().await.unwrap().unwrap().path();
                let bytes = tokio::fs::read(&path).await.unwrap();
                let mut row: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                row["body"]["created_at"] = serde_json::json!(Utc::now());
                tokio::fs::write(path, serde_json::to_vec(&row).unwrap())
                    .await
                    .unwrap();
            }
            assert!(inbox
                .inspect_wake_readiness(&root.id, now)
                .await
                .unwrap()
                .ready
                .is_none());
            assert!(
                matches!(
                    inbox
                        .inspect_runtime_startup(&root.id, receipt.generation)
                        .await,
                    Err(bamboo_domain::SessionInboxError::InvalidClaim(_)),
                ),
                "{case}"
            );
            assert_eq!(
                inbox.inspect(&root.id).await.unwrap().activation_generation,
                receipt.generation,
            );
            let router = coordinator.agent.activation_router().unwrap();
            let owner = router
                .register_session_run(&root, "prior-logical-owner")
                .await
                .unwrap();
            let result = owner.finish(0).await;
            assert!(
                matches!(result, Err(ref error) if error.to_string().contains("lacks a current disposition")),
                "{case}: {result:?}"
            );
            wait_for_actor_startup_to_settle(&coordinator, &root.id).await;
            assert_eq!(provider.0.lock().unwrap().len(), calls, "{case}");
            assert!(!inbox.was_admitted(&root.id, &envelope.id).await.unwrap());
            assert_eq!(tokio::fs::read(&main).await.unwrap(), prior_history);
            continue;
        }

        assert_eq!(provider.0.lock().unwrap().len(), 0);
        let mut events =
            ResumeExecutionPort::get_or_create_event_sender(coordinator.as_ref(), &root.id)
                .await
                .subscribe();

        // A crash here would leave the exact receipt staged and the wait
        // retired. The ordinary watchdog pass performs the recovery.
        coordinator
            .sweep_one_suspended_session(&root.id, None)
            .await;
        wait_for_actor_startup_to_settle(&coordinator, &root.id).await;
        assert_eq!(provider.0.lock().unwrap().len(), 1);
        let saved = store.load_session(&root.id).await.unwrap().unwrap();
        assert_eq!(
            store
                .load_session(&child_id)
                .await
                .unwrap()
                .unwrap()
                .last_run_status()
                .as_deref(),
            Some("running"),
        );
        assert_eq!(
            saved
                .messages
                .iter()
                .filter(|message| {
                    bamboo_domain::is_matching_session_message(message, &envelope)
                })
                .count(),
            1
        );

        coordinator
            .sweep_one_suspended_session(&root.id, None)
            .await;
        wait_for_actor_startup_to_settle(&coordinator, &root.id).await;
        assert_eq!(provider.0.lock().unwrap().len(), 1);

        let message = saved
            .messages
            .iter()
            .find(|message| message.id == envelope.id.as_str())
            .unwrap();
        let mut appended = 0;
        let mut saw_provider_token = false;
        while let Ok(event) = events.try_recv() {
            match event {
                AgentEvent::MessageAppended {
                    message_id,
                    session_id,
                    content,
                    ..
                } if message_id == message.id => {
                    assert!(
                        !saw_provider_token,
                        "expiry was announced after provider output"
                    );
                    assert_eq!(session_id, root.id);
                    assert_eq!(content, message.content);
                    appended += 1;
                }
                AgentEvent::Token { .. } => saw_provider_token = true,
                _ => {}
            }
        }
        assert_eq!(appended, 1, "the recovered expiry must stream exactly once");
        assert!(
            saw_provider_token,
            "provider output was missing from the stream"
        );
    }
}
