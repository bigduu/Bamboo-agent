use super::*;
use bamboo_domain::{ActorDirectoryPort, SessionMessageEnvelope, SupervisedRootOutcomeResult};
use bamboo_engine::BashResumeHook;

pub(super) const INPUT: &str = "Verify the held background command and report its result.";
const SNAPSHOT_SOURCE: &str = "subscription-background-snapshot-source";
const SNAPSHOT_FAILURE: &str = "Keep the failed command's output available.";
const SNAPSHOT_STOP: &str = "Keep the stopped command's output available.";
const LIVE_OUTPUT: &str = "checking-build";
const EARLY_OUTPUT: &str = "building-artifact";
const FAILED_OUTPUT: &str = "build-step-failed";
const STOP_OUTPUT: &str = "waiting-for-artifact";
const COMMAND: &str = "start-managed-background-exec";
const HOLD_TASK: &str = "hold-legacy-checkpoint";
const WRITE_SCRIPT: &str = "write-managed-background-script";
const SCRIPT_NAME: &str = "check artifact.sh";
const SCRIPT_COMMAND: &str = "bash './check artifact.sh'";
const OUTPUT: &str = "managed-background-exec-finished";
const RELEASE_FILE: &str = "managed-exec-release";
const PID_FILE: &str = "managed-exec-pid";
const CRASH_STAGE: &str = "after-native-exec-final";
const MARKER_ENV: &str = "BAMBOO_2662_MARKER";
const TEST_NAME: &str = "app_state::supervised_root_run::tests::subscribed_background_exec_delivers_once_after_owned_host_restart";

struct ReleaseGate(std::path::PathBuf);

impl Drop for ReleaseGate {
    fn drop(&mut self) {
        let _ = std::fs::write(&self.0, b"release");
    }
}

fn callback(message: &Message) -> Option<SessionMessageEnvelope> {
    let marker = message.metadata.as_ref()?.get("session_message")?;
    (marker["body"]["instruction"] == "background_exec_completed")
        .then(|| serde_json::from_value(marker.clone()).unwrap())
}

fn startup_failure(
    probe: &Probe,
    operation: &str,
    result: &Message,
    receipt: Option<&Value>,
) -> LLMError {
    let status = match receipt.and_then(|receipt| receipt["status"].as_str()) {
        Some(status @ ("running" | "completed" | "failed" | "stopped" | "cancelled")) => {
            Some(status)
        }
        Some(_) => Some("unknown"),
        None => None,
    };
    let failure_kind = if result
        .content
        .contains(&format!("./{SCRIPT_NAME}: No such file or directory"))
    {
        Some("fixture_script_not_found")
    } else if result.content.contains("No such file or directory") {
        Some("not_found")
    } else if result.content.contains("Permission denied") {
        Some("permission_denied")
    } else {
        None
    };
    let script_exists = probe
        .diagnostic_home
        .lock()
        .unwrap()
        .as_ref()
        .map(|home| home.join("source-workspace").join(SCRIPT_NAME).is_file());
    *probe.background_start_failure.lock().unwrap() = Some(json!({
        "operation": operation,
        "tool_success": result.tool_success,
        "status": status,
        "exit_code": receipt.and_then(|receipt| receipt["exit_code"].as_i64()),
        "has_session_id": receipt.is_some_and(|receipt| receipt["session_id"].is_string()),
        "failure_kind": failure_kind,
        "fixture_script_exists": script_exists,
    }));
    LLMError::RequestFailed("fixture background command startup failed".to_owned())
}

pub(super) async fn stream(probe: &Probe, messages: &[Message]) -> Result<LLMStream, LLMError> {
    probe.source_calls.fetch_add(1, Ordering::SeqCst);
    let snapshot_failure = messages
        .iter()
        .any(|message| message.content.contains(SNAPSHOT_FAILURE));
    let snapshot_stop = messages
        .iter()
        .any(|message| message.content.contains(SNAPSHOT_STOP));
    let script_write = messages
        .iter()
        .find(|message| message.tool_call_id.as_deref() == Some(WRITE_SCRIPT));
    if let Some(result) = script_write.filter(|result| result.tool_success != Some(true)) {
        return Err(startup_failure(probe, "Write", result, None));
    }
    assert!(messages
        .iter()
        .any(|message| { message.content.contains("Managed Session Delivery Summary") }));
    let tool = |id: String, name: &str, args: Value| ToolCall {
        id,
        tool_type: "function".into(),
        function: FunctionCall {
            name: name.into(),
            arguments: args.to_string(),
        },
    };
    let chunk = if let Some(completion) = messages.iter().find_map(callback) {
        let bamboo_domain::SessionMessageBody::RuntimeInstruction(instruction) = completion.body
        else {
            unreachable!()
        };
        let data = instruction.data.unwrap();
        assert_eq!(data["status"], "completed");
        assert_eq!(data["exit_code"], if snapshot_failure { 7 } else { 0 });
        let receipt = messages
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some(COMMAND))
            .unwrap();
        let receipt: Value = serde_json::from_str(&receipt.content).unwrap();
        assert_eq!(receipt["status"], "running");
        let result: Value = serde_json::from_str(data["result"].as_str().unwrap()).unwrap();
        if snapshot_failure {
            let output = result["output"].as_str().unwrap();
            assert!(output.starts_with(EARLY_OUTPUT));
            assert!(!output.contains(FAILED_OUTPUT));
            assert!(result["output_omitted_bytes"].as_u64().unwrap() > 0);
        } else {
            assert_eq!(result["output"], OUTPUT);
        }
        assert_eq!(receipt["session_id"], data["exec_session_id"]);
        if snapshot_failure {
            return Err(LLMError::RequestFailed(
                "fixture provider unavailable".to_owned(),
            ));
        }
        LLMChunk::Token(format!(
            "<!-- bamboo-handoff:v1 -->\n- **Task** Verify held command\n- **Conclusion** {HANDOFF_HEAD}\n- **Evidence** `{HANDOFF_EVIDENCE}`\n- **Risk** {HANDOFF_RISK}\n<!-- /bamboo-handoff:v1 -->"
        ))
    } else if let Some(result) = messages
        .iter()
        .find(|message| message.tool_call_id.as_deref() == Some(COMMAND))
    {
        let started = serde_json::from_str::<Value>(&result.content).ok();
        let handle = started
            .as_ref()
            .filter(|receipt| receipt["status"] == "running")
            .and_then(|receipt| receipt["session_id"].as_str());
        if handle.is_none() {
            return Err(startup_failure(
                probe,
                "exec_command",
                result,
                started.as_ref(),
            ));
        }
        // Obtain a real suspended supervised Run and original input receipt.
        // The fixture restores the historical command wait only after retirement.
        if messages
            .iter()
            .any(|message| message.tool_call_id.as_deref() == Some(HOLD_TASK))
        {
            LLMChunk::ToolCalls(vec![tool(
                "hold-until-checkpoint".into(),
                "SubAgent",
                json!({"intent":"wait", "until":{"deadline_ms":120000,
                    "conditions":[{"kind":"task_completed","target":"checkpoint"}]}}),
            )])
        } else {
            LLMChunk::ToolCalls(vec![tool(
                HOLD_TASK.into(),
                "Task",
                json!({"tasks":[{"id":"checkpoint","content":"Hold the fixture checkpoint","status":"pending"}]}),
            )])
        }
    } else {
        let home = probe.diagnostic_home.lock().unwrap();
        let home = home.as_ref().unwrap();
        let gate = home
            .join(RELEASE_FILE)
            .to_string_lossy()
            .replace('\'', "'\\''");
        let pid = home.join(PID_FILE).to_string_lossy().replace('\'', "'\\''");
        let wait =
            format!("printf '%s' \"$$\" > '{pid}'; while [ ! -f '{gate}' ]; do sleep 0.01; done");
        if snapshot_failure && script_write.is_none() {
            LLMChunk::ToolCalls(vec![tool(
                WRITE_SCRIPT.into(),
                "Write",
                json!({
                    "file_path": home.join("source-workspace").join(SCRIPT_NAME),
                    "content": format!(
                        "printf {LIVE_OUTPUT}\n{wait}\nprintf '{EARLY_OUTPUT}%9000s{FAILED_OUTPUT}' '' >&2\nexit 7\n"
                    ),
                }),
            )])
        } else {
            let command = if snapshot_failure {
                SCRIPT_COMMAND.to_owned()
            } else if snapshot_stop {
                format!("printf {STOP_OUTPUT}; {wait}")
            } else {
                format!("{wait}; printf {OUTPUT}")
            };
            LLMChunk::ToolCalls(vec![tool(
                COMMAND.into(),
                "exec_command",
                json!({
                    "cmd":command, "yield_time_ms":250,
                }),
            )])
        }
    };
    Ok(Box::pin(futures::stream::iter([
        Ok(chunk),
        Ok(LLMChunk::Done),
    ])))
}

async fn park_background_command(
    f: &Fixture,
    source_id: &str,
    input: &str,
) -> (Value, String, String) {
    let mut source = load(&f.state, source_id).await;
    source
        .agent_runtime_state
        .get_or_insert_with(Default::default)
        .set_permission_mode(SessionPermissionMode::Bypass);
    f.state.storage.save_session(&source).await.unwrap();
    let target = managed_target(&f.state, &f.reference, source_id).await;
    let admitted = invoke_managed_control(
        &f.state,
        &f.reference,
        "managed-background-exec",
        json!({"action":"followup", "target_session_id":source_id, "target_ref":target,
            "operation_id":"managed-background-exec", "message":input, "notify_on_material_event":true}),
    ).await;
    assert_eq!(admitted["notify_on_material_event"], true);

    let deadline = std::time::Instant::now() + WAIT;
    loop {
        if let Some(failure) = f.probe.background_start_failure.lock().unwrap().take() {
            panic!("native background command startup failed: {failure}");
        }
        let mut source = load(&f.state, source_id).await;
        assert!(source.pending_question.is_none());
        if let Some(fact) = source
            .runtime_metadata
            .as_ref()
            .and_then(|m| m.supervised_root_outcomes.as_ref())
            .and_then(|outcomes| outcomes.facts.last())
            .filter(|fact| fact.result == Some(SupervisedRootOutcomeResult::Suspended))
        {
            if !f
                .state
                .session_store
                .inspect_actor(source_id)
                .await
                .unwrap()
                .activation
                .is_some_and(|activation| activation.status.is_live())
            {
                let run_id = fact.run_id.clone();
                let command = source
                    .messages
                    .iter()
                    .find(|message| message.tool_call_id.as_deref() == Some(COMMAND))
                    .unwrap();
                let result: Value = serde_json::from_str(&command.content).unwrap();
                let handle = result["session_id"].as_str().unwrap().to_owned();
                assert!(source
                    .agent_runtime_state
                    .as_ref()
                    .unwrap()
                    .waiting_for_conditions
                    .is_some());
                // Retire the placeholder task in a fresh generation before
                // restoring the historical command-only checkpoint.
                let version = source
                    .task_list_version_meta()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap();
                source.task_list = None;
                source.set_task_list_version_meta((version + 1).to_string());
                let job = crate::legacy_exec_tests::seed_wait(&mut source, &run_id, &handle).await;
                f.state.storage.save_session(&source).await.unwrap();
                let saved = load(&f.state, source_id).await;
                f.state
                    .child_completion_coordinator
                    .arrange_bound_exec_self_resume(job, &saved);
                return (admitted, run_id, handle);
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "native background command did not park"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn pull_terminal_result(source_id: &str, handle: &str) -> Value {
    let tools = bamboo_tools::BuiltinToolExecutor::new();
    let mut ctx = bamboo_agent_core::ToolCtx::none("snapshot-cursor-check");
    ctx.session_id = Some(Arc::from(source_id));
    let bamboo_agent_core::ToolOutcome::Completed(result) = tools
        .registry()
        .get("write_stdin")
        .unwrap()
        .invoke(json!({"session_id": handle}), ctx)
        .await
        .unwrap()
    else {
        panic!("expected the ordinary terminal result");
    };
    serde_json::from_str(&result.result).unwrap()
}

pub(in crate::app_state) async fn exercise_exact_background_snapshot() {
    use actix_web::{http::StatusCode, test, App};

    // The relative script uses a workspace keyed by Session ID in the process-wide registry.
    // Give this fixture its own key when other Observer fixtures run in parallel.
    let f = Fixture::new_for_source(SNAPSHOT_SOURCE, true, Arc::new(Probe::default())).await;
    let gate = ReleaseGate(f.home.path().join(RELEASE_FILE));
    let input = format!("{INPUT} {SNAPSHOT_FAILURE}");
    let (_, run, handle) = park_background_command(&f, SNAPSHOT_SOURCE, &input).await;
    let birth = load(&f.state, SNAPSHOT_SOURCE).await.created_at;
    let script_path = f.home.path().join("source-workspace").join(SCRIPT_NAME);
    let recorded_script = std::fs::read_to_string(&script_path).unwrap();
    std::fs::remove_file(script_path).unwrap();
    let app = test::init_service(
        App::new()
            .app_data(f.state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let read = |session: &str, run: &str, birth: chrono::DateTime<chrono::Utc>, peer: &str| {
        test::TestRequest::get()
            .uri(&format!(
                "/api/v1/sessions/{session}/runs/{run}/background-commands/{handle}"
            ))
            .insert_header(("Bamboo-Session-Created-At", birth.to_rfc3339()))
            .peer_addr(peer.parse().unwrap())
            .to_request()
    };
    let local = "127.0.0.1:8080";
    let history: Value = test::call_and_read_body_json(
        &app,
        test::TestRequest::get()
            .uri(&format!("/api/v1/history/{SNAPSHOT_SOURCE}"))
            .peer_addr(local.parse().unwrap())
            .to_request(),
    )
    .await;
    let notice = history["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["metadata"]["runtime_kind"] == "background_exec_wait")
        .unwrap();
    assert_eq!(
        notice["metadata"]["background_exec_summary"]["kind"],
        "script"
    );
    assert_eq!(
        notice["metadata"]["background_exec_summary"]["name"],
        SCRIPT_NAME
    );
    assert!(notice["metadata"]
        .get("background_exec_invocation")
        .is_none());
    for (id, run_id, created_at) in [
        (ROOT_B, run.as_str(), birth),
        (SNAPSHOT_SOURCE, "successor-run", birth),
        (
            SNAPSHOT_SOURCE,
            run.as_str(),
            birth + chrono::Duration::seconds(1),
        ),
    ] {
        let response = test::call_service(&app, read(id, run_id, created_at, local)).await;
        assert_eq!(response.status(), StatusCode::GONE);
    }
    let unauthorized =
        test::call_service(&app, read(SNAPSHOT_SOURCE, &run, birth, "192.0.2.1:8080")).await;
    assert!(matches!(
        unauthorized.status(),
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
    ));

    for _ in 0..2 {
        let response = test::call_service(&app, read(SNAPSHOT_SOURCE, &run, birth, local)).await;
        assert_eq!(response.status(), StatusCode::OK);
        let data: Value = test::read_body_json(response).await;
        let observation = &data["observation"];
        assert_eq!(observation["status"], "running");
        assert_eq!(observation["output"], LIVE_OUTPUT);
        assert!(observation["last_output_at"].is_string());
        assert_eq!(data["invocation"]["command"], SCRIPT_COMMAND);
        assert_eq!(data["invocation"]["script"]["content"], recorded_script);
        assert_eq!(data["invocation"]["script"]["path"], "./check artifact.sh");
    }

    // The reader is absent when the command exits. The provider fails on the
    // next round, after the runtime has committed its own completion input.
    tokio::fs::write(&gate.0, b"release").await.unwrap();
    let deadline = std::time::Instant::now() + WAIT;
    loop {
        let source = load(&f.state, SNAPSHOT_SOURCE).await;
        if source.last_run_status().as_deref() == Some("error")
            && source
                .messages
                .iter()
                .any(|message| callback(message).is_some())
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "command failure was not committed"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let preview: Value =
        test::call_and_read_body_json(&app, read(SNAPSHOT_SOURCE, &run, birth, local)).await;
    let observation = &preview["observation"];
    let output = observation["output"].as_str().unwrap();
    assert!(output.ends_with(FAILED_OUTPUT));
    assert!(!output.contains(EARLY_OUTPUT));
    assert!(output.len() <= 8 * 1024);
    assert_eq!(observation["status"], "failed");
    assert_eq!(observation["exit_code"], 7);
    assert_eq!(observation["output_truncated"], true);
    assert!(observation["last_output_at"].is_string());
    assert!(observation["finished_at"].is_string());

    // Evict the capture through the ordinary cursor. The exact Run must
    // still expose the same recent output and terminal diagnostics.
    let pulled = pull_terminal_result(SNAPSHOT_SOURCE, &handle).await;
    assert!(pulled["output"].as_str().unwrap().starts_with(EARLY_OUTPUT));
    assert!(pulled["output_omitted_bytes"].as_u64().unwrap() > 0);
    assert!(bamboo_tools::tools::exec_command::observe_background_exec(
        SNAPSHOT_SOURCE,
        birth,
        &run,
        &handle
    )
    .await
    .is_none());
    let data: Value =
        test::call_and_read_body_json(&app, read(SNAPSHOT_SOURCE, &run, birth, local)).await;
    assert_eq!(data["observation"], *observation);
    assert_eq!(data["invocation"]["command"], SCRIPT_COMMAND);
    assert_eq!(data["invocation"]["script"]["content"], recorded_script);
    f.state.shutdown().await;
}

pub(in crate::app_state) async fn exercise_exact_background_stop() {
    use actix_web::{http::StatusCode, test, App};

    let f = Fixture::new_with_native_source(true).await;
    let _gate = ReleaseGate(f.home.path().join(RELEASE_FILE));
    let input = format!("{INPUT} {SNAPSHOT_STOP}");
    let (admitted, run_id, handle) = park_background_command(&f, ROOT_A, &input).await;
    settle_material_notices(&f).await;
    assert_eq!(
        f.probe.parent_calls.load(Ordering::SeqCst),
        0,
        "a command that is still waiting does not notify the Supervisor"
    );
    let hint = f
        .state
        .session_store
        .get_index_entry(ROOT_A)
        .await
        .and_then(|entry| entry.material_notification_hint)
        .expect("a managed wait keeps its existing material hint");
    let waiting = load(&f.state, ROOT_A).await;
    assert!(
        !bamboo_orchestration::managed_session::notification_source_settled(&waiting, &hint),
        "processing an earlier candidate must not retire the active wait's hint"
    );
    // A prior version could already have retired this hint while the command
    // waited. Simulate that persistent state before issuing the actual Stop.
    f.state
        .session_store
        .clear_material_notification_hint(ROOT_A, waiting.created_at, &hint)
        .await
        .unwrap();
    assert!(f
        .state
        .session_store
        .get_index_entry(ROOT_A)
        .await
        .is_some_and(|entry| entry.material_notification_hint.is_none()));
    let pid = std::fs::read_to_string(f.home.path().join(PID_FILE)).unwrap();
    let pid = pid.trim().parse::<u32>().unwrap();
    assert!(pid > 1);
    let app = test::init_service(
        App::new()
            .app_data(f.state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let stop = |session: &str, handle: &str, peer: &str| {
        test::TestRequest::post()
            .uri(&format!(
                "/api/v1/sessions/{session}/background-command-wait/cancel"
            ))
            .peer_addr(peer.parse().unwrap())
            .set_json(json!({"exec_session_id": handle}))
            .to_request()
    };
    let local = "127.0.0.1:8080";
    let stale = uuid::Uuid::new_v4().to_string();
    for (session, command) in [(ROOT_A, stale.as_str()), (ROOT_B, handle.as_str())] {
        let response = test::call_service(&app, stop(session, command, local)).await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
    }
    let unauthorized = test::call_service(&app, stop(ROOT_A, &handle, "192.0.2.1:8080")).await;
    assert!(matches!(
        unauthorized.status(),
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
    ));
    let process_exists = || {
        std::process::Command::new("/bin/kill")
            .args(["-0", &pid.to_string()])
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap()
            .success()
    };
    assert!(process_exists());
    let expected = json!({"status":"cancelled", "exec_session_id": &handle});
    for _ in 0..2 {
        let response = test::call_service(&app, stop(ROOT_A, &handle, local)).await;
        let status = response.status();
        let body = test::read_body_json::<Value, _>(response).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body, expected);
    }
    assert!(!process_exists(), "the receipt must follow process exit");
    let response = test::call_service(
        &app,
        test::TestRequest::get()
            .uri(&format!("/api/v1/sessions/{ROOT_A}"))
            .peer_addr(local.parse().unwrap())
            .to_request(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let session = test::read_body_json::<Value, _>(response).await;
    assert_eq!(
        session["session"]["last_run_status"], "cancelled",
        "{session}"
    );
    let source = load(&f.state, ROOT_A).await;
    assert!(source
        .messages
        .iter()
        .all(|message| callback(message).is_none()));
    let key = format!(
        "{}{handle}",
        bamboo_domain::BACKGROUND_EXEC_STOP_RECEIPT_PREFIX
    );
    let stopped: bamboo_domain::BackgroundExecStopReceipt =
        serde_json::from_str(source.metadata.get(&key).unwrap()).unwrap();
    assert!(stopped.confirmed);
    assert_eq!(stopped.native_run_id.as_deref(), Some(run_id.as_str()));
    let read = || {
        test::TestRequest::get()
            .uri(&format!(
                "/api/v1/sessions/{ROOT_A}/runs/{run_id}/background-commands/{handle}"
            ))
            .insert_header(("Bamboo-Session-Created-At", source.created_at.to_rfc3339()))
            .peer_addr(local.parse().unwrap())
            .to_request()
    };
    let before: Value = test::call_and_read_body_json(&app, read()).await;
    let observation = &before["observation"];
    assert_eq!(observation["status"], "stopped");
    assert_eq!(observation["output"], STOP_OUTPUT);
    assert!(observation["last_output_at"].is_string());
    assert!(observation["finished_at"].is_string());
    pull_terminal_result(ROOT_A, &handle).await;
    assert!(bamboo_tools::tools::exec_command::observe_background_exec(
        ROOT_A,
        source.created_at,
        &run_id,
        &handle,
    )
    .await
    .is_none());
    let after: Value = test::call_and_read_body_json(&app, read()).await;
    assert_eq!(after["observation"], *observation);

    // A stale reconciliation pass still carries the pre-Stop hint.
    f.state
        .session_store
        .clear_material_notification_hint(ROOT_A, source.created_at, &hint)
        .await
        .unwrap();
    let stopped_hint = f
        .state
        .session_store
        .get_index_entry(ROOT_A)
        .await
        .and_then(|entry| entry.material_notification_hint)
        .expect("a confirmed stop is discoverable after older hint retirement");
    assert_ne!(stopped_hint, hint);
    assert!(
        bamboo_orchestration::managed_session::notification_source_settled(&source, &stopped_hint)
    );

    drive_material_notices(&f, 1).await;
    settle_material_notices(&f).await;
    let supervisor = load(&f.state, &f.reference.session_id).await;
    let notices: Vec<_> = supervisor
        .messages
        .iter()
        .filter(|message| {
            message.metadata.as_ref().is_some_and(|metadata| {
                let body = &metadata["session_message"]["body"];
                body["instruction"] == "supervised_root_outcome_v1"
                    && body["data"]["run_id"] == run_id
            })
        })
        .collect();
    let [notice] = notices.as_slice() else {
        panic!("expected one notice for the stopped managed Run");
    };
    let data = &notice.metadata.as_ref().unwrap()["session_message"]["body"]["data"];
    assert_eq!(data["target_session_id"], ROOT_A);
    assert_eq!(data["status"], "cancelled");
    assert_eq!(data["inputs"][0]["receipt_id"], admitted["receipt_id"]);
    let receipt = bamboo_domain::SessionMessageId::parse(notice.id.clone()).unwrap();
    assert!(f
        .state
        .session_inbox
        .was_admitted(&f.reference.session_id, &receipt)
        .await
        .unwrap());
    assert_eq!(f.probe.parent_calls.load(Ordering::SeqCst), 1);
    assert_eq!(f.probe.source_calls.load(Ordering::SeqCst), 3);
    f.state.shutdown().await;
}

async fn worker_before_delivery() {
    let f = Fixture::new_with_native_source(true).await;
    let gate = ReleaseGate(f.home.path().join(RELEASE_FILE));
    let (admitted, original_run, handle) = park_background_command(&f, ROOT_A, INPUT).await;
    assert_eq!(
        bamboo_tools::tools::bash_runtime::get_shell(&handle)
            .unwrap()
            .status(),
        "running"
    );
    let mut source = load(&f.state, ROOT_A).await;
    source.add_message(Message::assistant("Later transcript entry.", None));
    assert!(
        bamboo_orchestration::managed_session::notification_candidates(&source)
            .unwrap()
            .is_empty(),
        "a later append must not turn the same wait into a notification"
    );
    settle_material_notices(&f).await;
    assert_eq!(
        f.probe.parent_calls.load(Ordering::SeqCst),
        0,
        "an owned command wait must keep the Supervisor idle"
    );

    std::fs::write(&gate.0, b"release").unwrap();
    let source = settled(&f.state, ROOT_A).await;
    let outcomes = source
        .runtime_metadata
        .as_ref()
        .unwrap()
        .supervised_root_outcomes
        .as_ref()
        .unwrap();
    let [initial, terminal] = outcomes.facts.as_slice() else {
        panic!("expected the suspended and callback Runs");
    };
    assert_eq!(initial.run_id, original_run);
    assert_eq!(terminal.resumed_from, Some(initial.sequence));
    assert_eq!(
        terminal.result,
        Some(SupervisedRootOutcomeResult::Completed)
    );
    assert_eq!(terminal.inputs.len(), 1);
    let original = &initial.inputs[0];
    assert_eq!(
        original.receipt_id.as_str(),
        admitted["receipt_id"].as_str().unwrap()
    );
    assert_eq!(
        outcomes.material_inputs(terminal).collect::<Vec<_>>(),
        vec![original]
    );
    let [completion] = source
        .messages
        .iter()
        .filter_map(callback)
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    assert_eq!(terminal.inputs[0].receipt_id, completion.id);
    assert!(f
        .state
        .session_inbox
        .was_admitted(ROOT_A, &completion.id)
        .await
        .unwrap());
    let final_message = terminal.verified_final_message(&source).unwrap();
    assert_eq!(f.probe.source_calls.load(Ordering::SeqCst), 4);
    assert_eq!(f.probe.parent_calls.load(Ordering::SeqCst), 0);

    let marker = std::path::PathBuf::from(std::env::var_os(MARKER_ENV).unwrap());
    write_crash_marker(
        &marker,
        &json!({
            "boundary":CRASH_STAGE, "pid":std::process::id(), "home":f.home.path(),
            "reference":f.reference, "terminal_run":terminal.run_id, "final_message":final_message.message_id,
            "callback_id":completion.id, "callback_generation":terminal.inputs[0].generation,
        }),
    );
    std::future::pending::<()>().await;
    drop(f);
}

pub(in crate::app_state) async fn exercise_background_exec_handoff() {
    if std::env::var(CRASH_WORKER_ENV).as_deref() == Ok(CRASH_STAGE) {
        worker_before_delivery().await;
        return;
    }
    let outer = tempfile::tempdir().unwrap();
    let temporary = outer.path().join("tmp");
    std::fs::create_dir(&temporary).unwrap();
    let marker = outer.path().join("exec-final-marker.json");
    let stdout = outer.path().join("exec-final-stdout.log");
    let stderr = outer.path().join("exec-final-stderr.log");
    let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", TEST_NAME, "--nocapture", "--test-threads=1"])
        .env_clear()
        .env(CRASH_WORKER_ENV, CRASH_STAGE)
        .env(MARKER_ENV, &marker)
        .env("HOME", outer.path())
        .env("TMPDIR", &temporary)
        .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
        .env("RUST_MIN_STACK", "8388608")
        .current_dir(outer.path())
        .stdin(std::process::Stdio::null())
        .stdout(std::fs::File::create(&stdout).unwrap())
        .stderr(std::fs::File::create(&stderr).unwrap())
        .kill_on_drop(true);
    for name in [
        "LD_LIBRARY_PATH",
        "DYLD_LIBRARY_PATH",
        "DYLD_FALLBACK_LIBRARY_PATH",
    ] {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    let signal = kill_owned_at_marker(&mut command, &marker, &stdout, &stderr, CRASH_STAGE).await;
    let home = std::fs::canonicalize(signal["home"].as_str().unwrap()).unwrap();
    assert!(home.starts_with(std::fs::canonicalize(&temporary).unwrap()));
    let probe = Arc::new(Probe::default());
    let state = host(&home, probe.clone()).await;
    let reference = serde_json::from_value(signal["reference"].clone()).unwrap();
    let f = Fixture {
        home: outer,
        state,
        probe,
        reference,
    };

    let source = load(&f.state, ROOT_A).await;
    let completion = source.messages.iter().find_map(callback).unwrap();
    let replay = f
        .state
        .session_inbox
        .deliver_runtime_for_target(&completion, source.created_at)
        .await
        .unwrap();
    assert_eq!(replay.id.as_str(), signal["callback_id"].as_str().unwrap());
    assert_eq!(
        replay.generation,
        signal["callback_generation"].as_u64().unwrap()
    );
    drive_material_notices(&f, 1).await;
    settle_material_notices(&f).await;
    let parent = load(&f.state, &f.reference.session_id).await;
    let terminal_run = signal["terminal_run"].as_str().unwrap();
    let notices: Vec<_> = parent
        .messages
        .iter()
        .filter(|message| {
            message.content.starts_with("# Managed Session handoff")
                && message.content.contains(terminal_run)
        })
        .collect();
    let [notice] = notices.as_slice() else {
        panic!("exactly one terminal handoff after restart");
    };
    assert!(notice.content.contains(HANDOFF_HEAD));
    assert!(notice
        .content
        .contains(signal["final_message"].as_str().unwrap()));
    let receipt = bamboo_domain::SessionMessageId::parse(notice.id.clone()).unwrap();
    assert!(f
        .state
        .session_inbox
        .was_admitted(&f.reference.session_id, &receipt)
        .await
        .unwrap());
    assert_eq!(f.probe.parent_calls.load(Ordering::SeqCst), 1);
    assert_eq!(f.probe.source_calls.load(Ordering::SeqCst), 0);
    assert!(
        f.state
            .session_store
            .get_index_entry(ROOT_A)
            .await
            .is_some_and(|entry| entry.material_notification_hint.is_none()),
        "the historical wait must not keep a naturally completed source discoverable"
    );
    f.state.shutdown().await;
}
