use super::*;
use crate::tools::WriteStdinTool;
use serde_json::Value;
use tokio::io::{duplex, AsyncWriteExt};
use tokio::time::timeout;

#[test]
fn invocation_only_fields_do_not_inflate_the_shared_tool_budget() {
    let schema = ExecCommandTool.parameters_schema();
    for key in ["assumption", "service"] {
        assert!(schema["properties"].get(key).is_none());
    }
}

fn context(owner: &str) -> ToolCtx {
    let mut ctx = ToolCtx::none("exec-session-test");
    ctx.session_id = Some(Arc::from(owner));
    ctx
}

fn payload(outcome: ToolOutcome) -> Value {
    let ToolOutcome::Completed(result) = outcome else {
        panic!("exec sessions must return ordinary completed tool calls");
    };
    assert!(result.success);
    serde_json::from_str(&result.result).unwrap()
}

#[tokio::test]
async fn captures_split_utf8_and_prompts_without_newlines() {
    let state = PolledShellState::new().unwrap();
    let (mut writer, reader) = duplex(16);
    let pump = tokio::spawn(pump_polled_stream(reader, state.clone()));
    writer.write_all(&[0xe6, 0xb1]).await.unwrap();
    tokio::task::yield_now().await;
    writer.write_all(&[0x89, b'>']).await.unwrap();
    drop(writer);
    pump.await.unwrap();
    state.finish("completed", Some(0)).await;
    let result = state.take("unused", None).await;
    assert_eq!(result.output, "汉>");
    assert!(result.session_id.is_none());
}

#[tokio::test]
async fn capture_and_response_limits_report_omissions_and_advance_cursor() {
    let state = PolledShellState::new().unwrap();
    state.push(&vec![b'x'; MAX_CAPTURE_BYTES + 100]).await;
    state.finish("completed", Some(0)).await;
    let result = state.take("unused", Some(1)).await;
    assert_eq!(result.output, "xx");
    assert_eq!(result.output_omitted_bytes, MAX_CAPTURE_BYTES + 98);
    let second = state.take("unused", None).await;
    assert!(second.output.is_empty());
    assert_eq!(second.output_omitted_bytes, 0);
}

#[tokio::test]
async fn retained_log_reports_evicted_offsets_and_preserves_utf8_page_boundaries() {
    let state = PolledShellState::create(true, false).unwrap();
    let text = "界".repeat(MAX_CAPTURE_BYTES / 3 + 20);
    state.push(text.as_bytes()).await;
    let preview = state.take("log-handle", Some(2)).await;
    let available = preview.output_log.unwrap();
    assert_eq!(available.end_offset, text.len() as u64);
    assert!(available.start_offset > 0);
    assert!(available.end_offset - available.start_offset <= MAX_CAPTURE_BYTES as u64);

    let captured = state.output.lock().await;
    let log = captured.retained_log.as_ref().unwrap();
    assert!(log.read(0, None).is_err());
    assert!(log.read(available.start_offset + 1, None).is_err());
    assert!(log.read(available.start_offset, Some(1)).is_err());
    assert_eq!(log.read(available.start_offset, Some(2)).unwrap(), "界界");
    assert_eq!(log.read(available.end_offset, None).unwrap(), "");
}

#[test]
fn retained_log_reads_utf8_across_the_ring_boundary() {
    let mut bytes = VecDeque::with_capacity(16);
    let capacity = bytes.capacity();
    bytes.extend(std::iter::repeat_n(b'x', capacity - 1));
    bytes.drain(..capacity - 2);
    bytes.extend("界🙂tail".as_bytes());
    let (head, tail) = bytes.as_slices();
    assert_eq!(head, &[b'x', "界".as_bytes()[0]]);
    assert!(!tail.is_empty());

    let log = RetainedOutputLog {
        first_offset: 20,
        bytes,
    };
    assert!(log.read(22, None).is_err());
    assert_eq!(log.read(21, Some(2)).unwrap(), "界");
    assert_eq!(log.read(24, Some(2)).unwrap(), "🙂ta");
}

#[tokio::test]
async fn response_budget_accounts_for_json_escaping_and_utf8_without_miscounting_omissions() {
    let text = "\0\"\\汉🙂\n\r\t\u{8}\u{c}\u{1f}/\u{7f}\u{2028}\u{2029}".repeat(40);
    for tokens in 1..=64 {
        let state = PolledShellState::new().unwrap();
        state.push(text.as_bytes()).await;
        state.finish("completed", Some(7)).await;
        let result = state.take("unused", Some(tokens)).await;
        let encoded = serde_json::to_string(&result.output).unwrap();
        assert!(encoded.len() <= tokens * 4);
        assert!(text.starts_with(&result.output));
        assert_eq!(
            result.output_omitted_bytes,
            text.len() - result.output.len()
        );
        assert_eq!(result.exit_code, Some(7));
        if let Some(next) = text[result.output.len()..].chars().next() {
            let mut longer = result.output.clone();
            longer.push(next);
            assert!(serde_json::to_string(&longer).unwrap().len() > tokens * 4);
        }
    }
}

#[tokio::test]
async fn tiny_output_budget_preserves_running_session_metadata() {
    let state = PolledShellState::new().unwrap();
    let text = "\0\"\\汉🙂";
    state.push(text.as_bytes()).await;
    let result = state.take("running-handle", Some(1)).await;
    assert!(result.output.is_empty());
    assert_eq!(serde_json::to_string(&result.output).unwrap().len(), 2);
    assert_eq!(result.output_omitted_bytes, text.len());
    let envelope = serde_json::to_value(&result).unwrap();
    assert_eq!(envelope["session_id"], "running-handle");
    assert_eq!(envelope["status"], "running");
    // This cap covers the encoded output string; required protocol metadata is
    // additional even when the requested body budget is only four bytes.
    assert!(serde_json::to_string(&result).unwrap().len() > 4);
}

#[tokio::test(start_paused = true)]
async fn quiet_poll_advisory_counts_three_delivered_polls_once_per_streak() {
    let state = PolledShellState::new().unwrap();
    let initial = state.take("quiet-handle", None).await;
    assert!(initial.polling.unwrap().advisory.is_none());
    for count in 1..QUIET_POLL_ADVISORY_POLLS {
        let result = state
            .take_poll("quiet-handle", None, Some(EmptyPoll::Deliver))
            .await;
        let progress = result.polling.unwrap();
        assert_eq!(progress.consecutive_empty_readouts, count + 1);
        assert!(progress.advisory.is_none());
    }
    let result = state
        .take_poll("quiet-handle", None, Some(EmptyPoll::Deliver))
        .await;
    assert_eq!(result.session_id.as_deref(), Some("quiet-handle"));
    assert_eq!(result.status, "running");
    assert!(result.exit_code.is_none());
    let progress = result.polling.unwrap();
    assert_eq!(progress.elapsed_ms, 0);
    assert_eq!(progress.output_idle_ms, 0);
    assert_eq!(progress.state, "waiting");
    assert!(!progress.exit_observed);
    assert_eq!(progress.advisory, Some(QUIET_POLL_ADVISORY));
    assert!(!state.is_complete().await);

    // A legitimate long command remains pending, even beyond the advisory.
    tokio::time::advance(Duration::from_secs(3600)).await;
    let later = state
        .take_poll("quiet-handle", None, Some(EmptyPoll::Deliver))
        .await;
    assert_eq!(later.status, "running");
    assert!(later.exit_code.is_none());
    assert!(later.polling.unwrap().advisory.is_none());
    state.finish("completed", Some(7)).await;
    let terminal = state.take("quiet-handle", None).await;
    assert_eq!(terminal.status, "completed");
    assert_eq!(terminal.exit_code, Some(7));
    assert!(terminal.session_id.is_none());
    assert!(terminal.polling.is_none());
}

#[tokio::test(start_paused = true)]
async fn raw_readouts_keep_the_existing_diagnosis_silence_boundary() {
    let state = PolledShellState::new().unwrap();
    for _ in 0..QUIET_POLL_DIAGNOSIS_READOUTS {
        let result = state.take("short-polls", None).await;
        assert_eq!(result.polling.unwrap().state, "waiting");
    }
    tokio::time::advance(QUIET_POLL_DIAGNOSIS_AFTER - Duration::from_millis(1)).await;
    let before = state.take("short-polls", None).await;
    assert_eq!(before.polling.unwrap().state, "waiting");
    tokio::time::advance(Duration::from_millis(1)).await;
    let at_boundary = state.take("short-polls", None).await;
    let progress = at_boundary.polling.unwrap();
    assert_eq!(progress.state, "needs_diagnosis");
    assert!(progress.advisory.is_none());
}

#[tokio::test(start_paused = true)]
async fn captured_output_resets_quiet_polling_even_when_the_response_cap_omits_it() {
    let state = PolledShellState::new().unwrap();
    tokio::time::advance(QUIET_POLL_DIAGNOSIS_AFTER).await;
    for _ in 1..QUIET_POLL_ADVISORY_POLLS {
        state
            .take_poll("output-resumes", None, Some(EmptyPoll::Deliver))
            .await;
    }
    // One token cannot render either character, but capture made progress.
    state.push("\0汉".as_bytes()).await;
    let resumed = state
        .take_poll("output-resumes", Some(1), Some(EmptyPoll::Deliver))
        .await;
    assert!(resumed.output.is_empty());
    assert_eq!(resumed.output_omitted_bytes, 4);
    let progress = resumed.polling.unwrap();
    assert_eq!(progress.elapsed_ms, 90_000);
    assert_eq!(progress.output_idle_ms, 0);
    assert_eq!(progress.consecutive_empty_readouts, 0);
    assert!(progress.advisory.is_none());

    tokio::time::advance(QUIET_POLL_DIAGNOSIS_AFTER).await;
    let first_empty = state
        .take_poll("output-resumes", None, Some(EmptyPoll::Deliver))
        .await;
    assert!(first_empty.polling.unwrap().advisory.is_none());
    state.push(b"").await;
    let second_empty = state
        .take_poll("output-resumes", None, Some(EmptyPoll::Deliver))
        .await;
    assert_eq!(second_empty.polling.unwrap().consecutive_empty_readouts, 2);
    let third_empty = state
        .take_poll("output-resumes", None, Some(EmptyPoll::Deliver))
        .await;
    assert!(third_empty.polling.unwrap().advisory.is_some());
    state.reset_poll_advisory().await;
    state.reset_empty_readouts().await;
    let after_input = state
        .take_poll("output-resumes", None, Some(EmptyPoll::Deliver))
        .await;
    let progress = after_input.polling.unwrap();
    assert_eq!(progress.consecutive_empty_readouts, 1);
    assert!(progress.advisory.is_none());
}

#[tokio::test(start_paused = true)]
async fn exit_observed_during_capture_is_not_a_terminal_result() {
    let state = PolledShellState::new().unwrap();
    state
        .take_poll("draining", None, Some(EmptyPoll::Deliver))
        .await;
    let pending = serde_json::to_value(
        state
            .take_poll("draining", None, Some(EmptyPoll::Deliver))
            .await,
    )
    .unwrap();
    assert_eq!(pending["polling"]["exit_observed"], false);
    assert!(pending.get("exit_code").is_none());
    state.mark_process_exited();
    let draining = serde_json::to_value(
        state
            .take_poll("draining", None, Some(EmptyPoll::Deliver))
            .await,
    )
    .unwrap();
    assert_eq!(draining["polling"]["exit_observed"], true);
    assert_eq!(draining["status"], "running");
    assert_eq!(draining["session_id"], "draining");
    assert!(draining.get("exit_code").is_none());
    assert!(draining["polling"].get("advisory").is_none());
    state.push(b"tail").await;
    state.finish("completed", Some(0)).await;
    let terminal = serde_json::to_value(state.take("draining", None).await).unwrap();
    assert_eq!(terminal["status"], "completed");
    assert_eq!(terminal["output"], "tail");
    assert_eq!(terminal["exit_code"], 0);
    assert!(terminal.get("session_id").is_none());
    assert!(terminal.get("polling").is_none());
}

#[tokio::test(start_paused = true)]
async fn deferred_poll_is_counted_only_when_its_current_result_is_delivered() {
    let state = PolledShellState::new().unwrap();
    let old = Arc::<str>::from("canceled-call");
    let current = Arc::<str>::from("current-call");
    for _ in 1..QUIET_POLL_ADVISORY_POLLS {
        let delivered = state
            .take_poll("handle", None, Some(EmptyPoll::Deliver))
            .await;
        assert!(delivered.polling.unwrap().advisory.is_none());
    }
    let canceled = state
        .take_poll("handle", None, Some(EmptyPoll::Defer(&old)))
        .await;
    assert!(canceled.polling.unwrap().advisory.is_none());
    let first = state
        .take_poll("handle", None, Some(EmptyPoll::Defer(&current)))
        .await;
    assert!(first.polling.unwrap().advisory.is_none());
    assert!(state.finish_empty_poll(&old).await.is_none());
    let continued = state
        .take_poll("handle", None, Some(EmptyPoll::Continue(&current)))
        .await;
    assert_eq!(
        continued.polling.unwrap().advisory,
        Some(QUIET_POLL_ADVISORY)
    );
    assert!(state.finish_empty_poll(&current).await.is_none());

    state.reset_poll_advisory().await;
    for _ in 1..QUIET_POLL_ADVISORY_POLLS {
        state
            .take_poll("handle", None, Some(EmptyPoll::Deliver))
            .await;
    }
    state
        .take_poll("handle", None, Some(EmptyPoll::Defer(&current)))
        .await;
    state.push(b"progress between reads").await;
    state.take("handle", None).await;
    let resumed = state
        .take_poll("handle", None, Some(EmptyPoll::Continue(&current)))
        .await;
    assert!(resumed.polling.unwrap().advisory.is_none());
    assert!(state.finish_empty_poll(&current).await.is_none());
    let next = state
        .take_poll("handle", None, Some(EmptyPoll::Deliver))
        .await;
    assert!(next.polling.unwrap().advisory.is_none());
}

#[test]
fn workdir_accepts_workspace_and_nested_paths_but_rejects_other_directories() {
    let directory = tempfile::tempdir().unwrap();
    let workspace = directory.path().join("workspace");
    let nested = workspace.join("nested");
    let outside = directory.path().join("workspace-other");
    std::fs::create_dir_all(&nested).unwrap();
    std::fs::create_dir(&outside).unwrap();
    let owner = format!("workdir-{}", uuid::Uuid::new_v4());
    workspace_state::publish_resolved_workspace(&owner, workspace.clone());

    assert_eq!(
        resolve_cwd(&owner, None).unwrap(),
        workspace.canonicalize().unwrap()
    );
    assert_eq!(
        resolve_cwd(&owner, Some("nested")).unwrap(),
        nested.canonicalize().unwrap()
    );
    assert_eq!(
        resolve_cwd(&owner, Some(nested.to_str().unwrap())).unwrap(),
        nested.canonicalize().unwrap()
    );
    for requested in ["../workspace-other", outside.to_str().unwrap()] {
        assert!(matches!(
            resolve_cwd(&owner, Some(requested)),
            Err(ToolError::InvalidArguments(message)) if message.contains("within the current session workspace")
        ));
    }
}

#[cfg(unix)]
#[test]
fn workdir_canonicalizes_workspace_and_rejects_symlink_escape() {
    let directory = tempfile::tempdir().unwrap();
    let workspace = directory.path().join("workspace");
    let nested = workspace.join("nested");
    let outside = directory.path().join("outside");
    let workspace_alias = directory.path().join("workspace-alias");
    std::fs::create_dir_all(&nested).unwrap();
    std::fs::create_dir(&outside).unwrap();
    std::os::unix::fs::symlink(&workspace, &workspace_alias).unwrap();
    std::os::unix::fs::symlink(&outside, workspace.join("escape")).unwrap();
    let owner = format!("workdir-symlink-{}", uuid::Uuid::new_v4());
    workspace_state::publish_resolved_workspace(&owner, workspace_alias);

    assert_eq!(
        resolve_cwd(&owner, Some("nested")).unwrap(),
        nested.canonicalize().unwrap()
    );
    assert!(matches!(
        resolve_cwd(&owner, Some("escape")),
        Err(ToolError::InvalidArguments(message)) if message.contains("within the current session workspace")
    ));
}

#[cfg(unix)]
mod process_tests {
    use super::*;
    use bamboo_agent_core::{BashCompletionInfo, BashCompletionSink};
    use bamboo_infrastructure::process::{
        CommandEnvironmentDiagnostics, CommandEnvironmentSource, PythonDiscoveryDiagnostics,
    };
    use bamboo_infrastructure::test_support::{
        override_command_environment, CommandEnvironmentOverrideGuard,
    };
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn environment() -> CommandEnvironmentOverrideGuard {
        override_command_environment(
            HashMap::from([("PATH".into(), "/usr/bin:/bin".into())]),
            CommandEnvironmentDiagnostics {
                source: CommandEnvironmentSource::InheritedProcess,
                import_shell: None,
                import_error: None,
                path: Some("/usr/bin:/bin".into()),
                path_entries: Some(2),
                python: PythonDiscoveryDiagnostics {
                    configured: None,
                    resolved: None,
                    invocation: None,
                    source: None,
                    tried: Vec::new(),
                    tried_preview: Vec::new(),
                    tried_total: 0,
                    tried_truncated: false,
                    hint: None,
                },
            },
        )
    }

    async fn start(cmd: String, owner: &str, interactive: bool) -> Value {
        payload(
            ExecCommandTool::new()
                .invoke(
                    json!({"cmd":cmd,"yield_time_ms":250,"interactive":interactive}),
                    context(owner),
                )
                .await
                .unwrap(),
        )
    }

    async fn poll(id: &str, owner: &str) -> Value {
        payload(
            WriteStdinTool::new()
                .invoke(
                    json!({"session_id":id,"yield_time_ms":2000}),
                    context(owner),
                )
                .await
                .unwrap(),
        )
    }

    #[tokio::test]
    async fn headless_pairs_guard_concurrent_commands_before_writing_or_stopping() {
        let _environment = environment();
        let owner = "headless-poll-pair";
        let scope = Arc::new(ExecCommandScope::default());
        let first = scope.scope(start("cat".into(), owner, true)).await;
        let second = scope.scope(start("cat".into(), owner, true)).await;
        assert!(first["command_id"].is_u64() && second["command_id"].is_u64());
        assert_ne!(first["command_id"], second["command_id"]);
        let stdin = WriteStdinTool::new();
        for attempt in [
            json!({"session_id":first["session_id"]}),
            json!({"session_id":first["session_id"],"command_id":second["command_id"],"chars":"unexpected","eof":true}),
            json!({"session_id":first["session_id"],"command_id":second["command_id"],"chars":"\u{3}"}),
        ] {
            let error = stdin.invoke(attempt, context(owner)).await.unwrap_err();
            assert!(error.to_string().contains("command_id"), "{error}");
        }
        let send = json!({"session_id":first["session_id"],"command_id":first["command_id"],"chars":"only this","eof":true});
        assert!(stdin
            .invoke(send.clone(), context("different-owner"))
            .await
            .is_err());
        let result = payload(stdin.invoke(send, context(owner)).await.unwrap());
        assert_eq!(result["command_id"], first["command_id"]);
        assert_eq!(result["output"], "only this");
        assert_eq!(result["exit_code"], 0);
        // An explicit wrong id is rejected even when just one command remains.
        let interrupt = json!({"session_id":second["session_id"],"command_id":first["command_id"],"chars":"\u{3}"});
        assert!(stdin.invoke(interrupt, context(owner)).await.is_err());
        let single = json!({"session_id":second["session_id"],"chars":"\u{3}"});
        let stopped = payload(stdin.invoke(single, context(owner)).await.unwrap());
        assert_eq!(stopped["status"], "killed");
        assert_eq!(stopped["command_id"], second["command_id"]);
        assert!(scope.finish().await);
    }

    #[tokio::test]
    async fn headless_natural_shell_exit_reaps_same_group_descendants() {
        let _environment = environment();
        let scope = Arc::new(ExecCommandScope::default());
        let receipt = payload(
            scope
                .scope(ExecCommandTool::new().invoke(
                    json!({"cmd":"sleep 8 </dev/null >/dev/null 2>&1 & printf %s \"$!\"; exit 7"}),
                    context("headless-natural-exit"),
                ))
                .await
                .unwrap(),
        );
        assert_eq!(receipt["exit_code"], 7);
        let child = receipt["output"].as_str().unwrap().parse::<u32>().unwrap();
        assert!(!fork_process_running(child));
        assert!(scope.finish().await);
    }

    #[tokio::test]
    async fn headless_log_reads_validate_the_launch_pair_even_after_exit() {
        let _environment = environment();
        let scope = Arc::new(ExecCommandScope::default());
        let owner = "headless-log-read";
        let result = payload(
            scope
                .scope(ExecCommandTool::new().invoke(
                    json!({"cmd":"printf retained", "retain_output":true}),
                    context(owner),
                ))
                .await
                .unwrap(),
        );
        let id = result["command_id"].as_u64().unwrap();
        let log = &result["output_log"]["session_id"];
        let page =
            |command_id| json!({"session_id":log, "command_id":command_id, "output_offset":0});
        let stdin = WriteStdinTool::new();
        assert!(stdin.invoke(page(id + 1), context(owner)).await.is_err());
        let read = payload(stdin.invoke(page(id), context(owner)).await.unwrap());
        assert_eq!(read["output"], "retained");
        assert_eq!(read["command_id"], id);
        assert!(scope.finish().await);
    }

    #[tokio::test]
    async fn headless_success_only_stops_this_invocations_transient_work() {
        let _environment = environment();
        let owner = "headless-service";
        let scope = Arc::new(ExecCommandScope::default());
        let other = Arc::new(ExecCommandScope::default());
        let unrelated = other.scope(start("cat".into(), owner, true)).await;
        let transient = scope.scope(start("cat".into(), owner, true)).await;
        let service = payload(
            scope
                .scope(ExecCommandTool::new().invoke(
                    json!({"cmd":"cat","interactive":true,"service":true,"yield_time_ms":250}),
                    context(owner),
                ))
                .await
                .unwrap(),
        );
        assert!(scope.finish().await);
        let status = |receipt: &Value| {
            let handle = receipt["session_id"].as_str().unwrap();
            let shell = owned_exec(owner, handle).unwrap();
            shell.polled.as_ref().unwrap().completed.status().0
        };
        assert!(status(&transient));
        assert!(!status(&service));
        assert!(!status(&unrelated));
        assert!(scope
            .scope(
                ExecCommandTool::new()
                    .invoke(json!({"cmd":"echo late", "service":true}), context(owner))
            )
            .await
            .is_err());
        // Cancellation covers explicit services too. A different invocation
        // with the same Bamboo owner remains independent.
        scope.cancel();
        assert!(scope.drain().await);
        assert!(status(&service));
        assert!(!status(&unrelated));
        assert!(other.finish().await);
        assert!(status(&unrelated));
    }

    #[tokio::test]
    async fn completed_process_log_pages_are_replayable_and_owner_scoped() {
        let _environment = environment();
        let owner = "test-retained-process-log";
        let text = "alpha\nbravo\ncharlie\n";
        let preview = payload(
            ExecCommandTool::new()
                .invoke(
                    json!({
                        "cmd":"printf 'alpha\\nbravo\\ncharlie\\n'",
                        "retain_output":true,
                        "max_output_tokens":3,
                        "yield_time_ms":2000,
                    }),
                    context(owner),
                )
                .await
                .unwrap(),
        );
        assert_eq!(preview["status"], "completed");
        assert_eq!(preview["exit_code"], 0);
        assert!(preview.get("session_id").is_none());
        assert!(preview["output_omitted_bytes"].as_u64().unwrap() > 0);
        assert_eq!(preview["output_log"]["end_offset"], text.len());
        let handle = preview["output_log"]["session_id"].as_str().unwrap();
        let shell = bash_runtime::get_shell(handle).expect("collected log remains available");
        let state = shell.polled.as_ref().unwrap();
        assert!(state.exec_permit.lock().unwrap().is_none());
        assert!(state._log_permit.is_some());
        assert!(!bash_runtime::uncollected_polled_shells_for_session(owner)
            .contains(&handle.to_owned()));
        let read =
            |offset| json!({"session_id":handle,"output_offset":offset,"max_output_tokens":3});
        let tool = WriteStdinTool::new();
        assert!(tool
            .invoke(read(0), context("different-owner"))
            .await
            .is_err());
        assert!(tool
            .invoke(json!({"session_id":handle}), context(owner))
            .await
            .is_err());
        assert!(tool
            .invoke(
                json!({"session_id":handle,"output_offset":0,"chars":"x"}),
                context(owner)
            )
            .await
            .is_err());
        let first = payload(tool.invoke(read(0), context(owner)).await.unwrap());
        assert_eq!(
            first,
            payload(tool.invoke(read(0), context(owner)).await.unwrap())
        );
        let mut assembled = String::new();
        let mut next = 0;
        for _ in 0..10 {
            let page = payload(tool.invoke(read(next), context(owner)).await.unwrap());
            assert_eq!(page["status"], "completed");
            assert_eq!(page["exit_code"], 0);
            assert!(page.get("output_omitted_bytes").is_none());
            assembled.push_str(page["output"].as_str().unwrap());
            next = page["output_log"]["next_offset"].as_u64().unwrap();
            assert_eq!(next, assembled.len() as u64);
            if next == text.len() as u64 {
                break;
            }
        }
        assert_eq!(assembled, text);
        bash_runtime::remove_shell(handle);
    }

    // Initial lifecycle fixture loops also stop on directory removal and
    // after 3000 ten-millisecond sleeps. This emergency fallback outlasts the
    // original observation deadlines and does not supply a cleanup assertion.
    struct InitialProcessCleanup<'a> {
        owner: &'a str,
        release: PathBuf,
    }

    impl Drop for InitialProcessCleanup<'_> {
        fn drop(&mut self) {
            // A failed setup/assertion still releases every test-owned fixture.
            // Product PASS is checked before this fallback is used.
            let _ = std::fs::write(&self.release, b"release");
            for id in bash_runtime::uncollected_polled_shells_for_session(self.owner) {
                if let Some(shell) = bash_runtime::get_shell(&id) {
                    let _ = futures::FutureExt::now_or_never(shell.kill());
                }
            }
        }
    }

    async fn await_initial_cleanup(shell: &bash_runtime::ShellSession) -> (bool, bool) {
        let state = shell.polled.as_ref().unwrap();
        state.wait(10_000).await;
        let reaped = state.process_exited();
        // Capture publication can wake us before the completion owner reaches
        // its registry removal. Keep the actual wait/drain proof separate.
        let removed = timeout(Duration::from_secs(2), async {
            while bash_runtime::get_shell(&shell.id).is_some() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .is_ok();
        // Keep expected-red cleanup distinct from the product observation.
        if !state.is_complete().await {
            shell.kill().await.unwrap();
            state.wait(10_000).await;
        }
        assert!(
            state.process_exited(),
            "test cleanup did not actually reap its owned leader/group"
        );
        assert!(
            state.is_complete().await,
            "test cleanup did not finish capture"
        );
        bash_runtime::remove_shell(&shell.id);
        (reaped, removed)
    }

    #[tokio::test]
    async fn cancelled_initial_exec_terminates_descendants_before_registry_removal() {
        let _environment = environment();
        assert!(crate::LocalTaskResources::current().is_none());
        let directory = tempfile::tempdir().unwrap();
        let owner = format!("initial-tree-{}", uuid::Uuid::new_v4());
        workspace_state::publish_resolved_workspace(&owner, directory.path().to_path_buf());
        let _cleanup = InitialProcessCleanup {
            owner: &owner,
            release: directory.path().join("release"),
        };
        let survivor = start("cat".into(), &owner, true).await;
        let survivor_id = survivor["session_id"].as_str().unwrap();
        let tool = ExecCommandTool::new();
        let mut invocation = tool.invoke(json!({"cmd":
            "sh -c 'fixture_dir=$(pwd -P); remaining=3000; printf started > descendant-started; while [ -d \"$fixture_dir\" ] && [ ! -f release ] && [ \"$remaining\" -gt 0 ]; do remaining=$((remaining - 1)); sleep 0.01; done; printf escaped > late-write' & printf '%s' \"$!\" > descendant-pid; wait"
        }), context(&owner));
        assert!(futures::poll!(invocation.as_mut()).is_pending());
        timeout(Duration::from_secs(3), async {
            while !directory.path().join("descendant-started").exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the real descendant must start before cancellation");
        let ids = bash_runtime::uncollected_polled_shells_for_session(&owner);
        let id = ids.iter().find(|id| id.as_str() != survivor_id).unwrap();
        let shell = bash_runtime::get_shell(id).unwrap();
        let descendant = std::fs::read_to_string(directory.path().join("descendant-pid")).unwrap();
        assert!(descendant.parse::<u32>().unwrap() > 0);
        drop(invocation);
        let (reaped_before_fallback, removed_after_cleanup) = await_initial_cleanup(&shell).await;
        std::fs::write(directory.path().join("release"), b"release").unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let late_write = directory.path().join("late-write").exists();
        let survivor_result = payload(WriteStdinTool::new().invoke(
            json!({"session_id":survivor_id,"chars":"still alive","eof":true,"yield_time_ms":2000}), context(&owner)
        ).await.unwrap());
        assert_eq!(survivor_result["status"], "completed");
        assert_eq!(survivor_result["exit_code"], 0);
        assert_eq!(survivor_result["output"], "still alive");
        eprintln!("INITIAL_TREE_CLEANUP descendant={descendant} reaped={reaped_before_fallback} removed={removed_after_cleanup} late_write={late_write} survivor_completed=true");
        assert!(
            reaped_before_fallback,
            "initial future cancellation did not reap the owned command tree"
        );
        assert!(
            removed_after_cleanup,
            "completed unpublished entry retained registry capacity"
        );
        assert!(
            !late_write,
            "a cancelled descendant executed after owned cleanup"
        );
    }

    #[tokio::test]
    async fn cancelled_initial_exec_after_natural_exit_retains_leader_until_tree_cleanup() {
        let _environment = environment();
        let directory = tempfile::tempdir().unwrap();
        let owner = format!("initial-natural-exit-{}", uuid::Uuid::new_v4());
        workspace_state::publish_resolved_workspace(&owner, directory.path().to_path_buf());
        let _cleanup = InitialProcessCleanup {
            owner: &owner,
            release: directory.path().join("release"),
        };
        let tool = ExecCommandTool::new();
        let mut invocation = tool.invoke(json!({"cmd":
            "sh -c 'fixture_dir=$(pwd -P); remaining=3000; printf started > descendant-started; while [ -d \"$fixture_dir\" ] && [ ! -f release ] && [ \"$remaining\" -gt 0 ]; do remaining=$((remaining - 1)); sleep 0.01; done; printf escaped > late-write' & printf '%s' \"$!\" > descendant-pid; exit 7"
        }), context(&owner));
        // Do not poll the invoking future again: it cannot deliver while its
        // completion task reaches the real natural-exit/capture-ready boundary.
        assert!(futures::poll!(invocation.as_mut()).is_pending());
        let ids = bash_runtime::uncollected_polled_shells_for_session(&owner);
        assert_eq!(ids.len(), 1);
        let shell = bash_runtime::get_shell(&ids[0]).unwrap();
        let handoff = shell.initial_handoff.as_ref().unwrap();
        timeout(Duration::from_secs(5), handoff.capture_ready())
            .await
            .unwrap();
        assert!(
            handoff.retained_leader_has_exited().unwrap(),
            "WNOWAIT must still observe our unreaped leader"
        );
        assert!(
            !shell.polled.as_ref().unwrap().process_exited(),
            "readiness is not an actual wait receipt"
        );
        assert!(directory.path().join("descendant-started").exists());
        drop(invocation);
        let (reaped_before_fallback, removed_after_cleanup) = await_initial_cleanup(&shell).await;
        std::fs::write(directory.path().join("release"), b"release").unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let late_write = directory.path().join("late-write").exists();
        eprintln!("INITIAL_NATURAL_EXIT_CLEANUP reaped={reaped_before_fallback} removed={removed_after_cleanup} late_write={late_write}");
        assert!(reaped_before_fallback);
        assert!(removed_after_cleanup);
        assert!(
            !late_write,
            "naturally orphaned descendant survived initial cancellation"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_initial_exec_before_completion_first_poll_retains_cleanup_request() {
        let _environment = environment();
        let directory = tempfile::tempdir().unwrap();
        let owner = format!("initial-before-poll-{}", uuid::Uuid::new_v4());
        let _cleanup = InitialProcessCleanup {
            owner: &owner,
            release: directory.path().join("release"),
        };
        let tool = ExecCommandTool::new();
        let mut invocation = tool.invoke(json!({"cmd":"sleep 30 & wait"}), context(&owner));
        assert!(futures::poll!(invocation.as_mut()).is_pending());
        let ids = bash_runtime::uncollected_polled_shells_for_session(&owner);
        assert_eq!(ids.len(), 1);
        let shell = bash_runtime::get_shell(&ids[0]).unwrap();
        drop(invocation);
        // No await has scheduled the completion task: Drop must retain the
        // unpublished entry until that owner actually waits and drains.
        let retained_before_completion = bash_runtime::get_shell(&shell.id).is_some();
        let reaped_before_completion = shell.polled.as_ref().unwrap().process_exited();
        let (reaped_before_fallback, removed_after_cleanup) = await_initial_cleanup(&shell).await;
        assert!(
            retained_before_completion,
            "initial Drop discarded authority before owned cleanup"
        );
        assert!(
            !reaped_before_completion,
            "completion unexpectedly ran before its first poll"
        );
        assert!(
            reaped_before_fallback,
            "initial cancellation was lost before first owner poll"
        );
        assert!(removed_after_cleanup);
    }

    #[tokio::test]
    async fn cancelled_later_poll_preserves_delivered_exec_handle() {
        let _environment = environment();
        let directory = tempfile::tempdir().unwrap();
        let owner = format!("delivered-later-poll-{}", uuid::Uuid::new_v4());
        let _cleanup = InitialProcessCleanup {
            owner: &owner,
            release: directory.path().join("release"),
        };
        let first = start("cat".into(), &owner, true).await;
        let id = first["session_id"].as_str().unwrap();
        let tool = WriteStdinTool::new();
        let mut invocation = tool.invoke(json!({"session_id":id}), context(&owner));
        assert!(futures::poll!(invocation.as_mut()).is_pending());
        drop(invocation);
        let shell = bash_runtime::get_shell(id).unwrap();
        shell.polled.as_ref().unwrap().wait(250).await;
        assert!(!shell.polled.as_ref().unwrap().process_exited());
        let result = payload(
            tool.invoke(
                json!({"session_id":id,"chars":"next round","eof":true,"yield_time_ms":2000}),
                context(&owner),
            )
            .await
            .unwrap(),
        );
        assert_eq!(result["status"], "completed");
        assert_eq!(result["exit_code"], 0);
        assert_eq!(result["output"], "next round");
    }

    #[tokio::test]
    async fn terminal_initial_delivery_reaps_before_returning_exact_exit_status() {
        let _environment = environment();
        let result = start(
            "printf out; printf err >&2; exit 7".into(),
            "initial-terminal-exact",
            false,
        )
        .await;
        assert_eq!(result["status"], "completed");
        assert_eq!(result["exit_code"], 7);
        assert!(result.get("session_id").is_none());
        assert!(result["output"].as_str().unwrap().contains("out"));
        assert!(result["output"].as_str().unwrap().contains("err"));
    }

    async fn initial_snapshot_fixture(
        owner: &str,
        directory: &Path,
    ) -> Arc<bash_runtime::ShellSession> {
        let state = PolledShellState::new().unwrap();
        state.push(b"early/").await;
        state.output.lock().await.omitted_bytes = 5;
        bash_runtime::spawn_polled(
            "fixture_dir=$(pwd -P); remaining=3000; while [ -d \"$fixture_dir\" ] && [ ! -f release ] && [ \"$remaining\" -gt 0 ]; do remaining=$((remaining - 1)); sleep 0.01; done; exit 7",
            directory,
            None,
            owner.to_owned(),
            false,
            state,
            None,
        )
        .await
        .unwrap()
    }

    // This unit writer controls the capture-state boundary, not an OS pipe
    // fault. The real child and unchanged completion task supply readiness:
    // nobody in this fixture calls mark_capture_ready or supplies a status.
    fn observe_initial_capture_writer(
        shell: &Arc<bash_runtime::ShellSession>,
        release: PathBuf,
        worker: &mut Option<tokio::task::JoinHandle<()>>,
    ) -> Option<(bool, bool)> {
        let state = shell.polled.as_ref().unwrap().clone();
        let handoff = shell.initial_handoff.as_ref().unwrap().clone();
        let (send, receive) = std::sync::mpsc::sync_channel(1);
        *worker = Some(tokio::spawn(async move {
            let written = {
                if let Ok(mut output) = state.output.try_lock() {
                    output.bytes.extend(b"tail");
                    output.omitted_bytes += 3;
                    output.error = Some("late capture error".to_owned());
                    true
                } else {
                    false
                }
            };
            let ready = if written {
                std::fs::write(release, b"release").unwrap();
                timeout(Duration::from_secs(5), handoff.capture_ready())
                    .await
                    .is_ok()
            } else {
                false
            };
            let _ = send.send((written, ready));
        }));
        // The second runtime worker executes the try_lock attempt while the
        // invoking worker stays at this exact commit boundary; no sleeps race.
        receive.recv_timeout(Duration::from_secs(6)).ok()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn initial_snapshot_commit_preserves_running_tail_error_and_omissions() {
        let _environment = environment();
        let directory = tempfile::tempdir().unwrap();
        let owner = format!("initial-snapshot-running-{}", uuid::Uuid::new_v4());
        let release = directory.path().join("release");
        let _cleanup = InitialProcessCleanup {
            owner: &owner,
            release: release.clone(),
        };
        let shell = initial_snapshot_fixture(&owner, directory.path()).await;
        let state = shell.polled.as_ref().unwrap();
        let mut delivery = InitialDelivery {
            shell: &shell,
            delivered: false,
        };
        let mut worker = None;
        let mut observation = None;
        let first = take_initial_result(&shell, None, &mut delivery, || {
            observation = observe_initial_capture_writer(&shell, release.clone(), &mut worker);
        })
        .await
        .unwrap();
        let worker_result = worker.unwrap().await;
        // A writer held off by the committed snapshot remains retrievable via
        // the running handle. Use the ordinary capture APIs for its next turn.
        state.push(b"tail").await;
        state.record_error("late capture error".to_owned()).await;
        state.output.lock().await.omitted_bytes += 3;
        std::fs::write(&release, b"release").unwrap();
        let last = payload(poll_result(&shell, 5_000, None, None).await);
        let (reaped, removed) = await_initial_cleanup(&shell).await;
        assert!(worker_result.is_ok());
        assert_eq!(observation, Some((false, false)));
        assert!(delivery.delivered);
        assert_eq!(first.session_id.as_deref(), Some(shell.id.as_str()));
        assert_eq!(first.status, "running");
        assert_eq!(first.output, "early/");
        assert_eq!(first.output_omitted_bytes, 5);
        assert!(first.error.is_none());
        assert!(last.get("session_id").is_none());
        assert_eq!(last["status"], "error");
        assert_eq!(last["exit_code"], 7);
        assert_eq!(last["output"], "tail");
        assert_eq!(last["output_omitted_bytes"], 3);
        assert_eq!(last["error"], "late capture error");
        assert!(reaped && removed);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn split_initial_snapshot_control_exposes_unretrievable_terminal_tail() {
        let _environment = environment();
        let directory = tempfile::tempdir().unwrap();
        let owner = format!("initial-snapshot-old-split-{}", uuid::Uuid::new_v4());
        let release = directory.path().join("release");
        let _cleanup = InitialProcessCleanup {
            owner: &owner,
            release: release.clone(),
        };
        let shell = initial_snapshot_fixture(&owner, directory.path()).await;
        let state = shell.polled.as_ref().unwrap();
        let mut delivery = InitialDelivery {
            shell: &shell,
            delivered: false,
        };
        // Source-bound negative control: the AE9 split (take, then deliver)
        // releases capture before the real second worker completes its write.
        let mut stale = state.take(&shell.id, None).await;
        let mut worker = None;
        let observation = observe_initial_capture_writer(&shell, release, &mut worker);
        let terminal = shell.deliver_initial().unwrap().unwrap();
        stale.session_id = None;
        stale.exit_code = terminal.code();
        stale.status = if stale.error.is_some() {
            "error"
        } else if terminal.code().is_none() {
            "killed"
        } else {
            "completed"
        };
        delivery.delivered = true;
        bash_runtime::remove_shell(&shell.id);
        let worker_result = worker.unwrap().await;
        let (reaped, removed) = await_initial_cleanup(&shell).await;
        let unreachable_tail = state.take(&shell.id, None).await;
        assert!(worker_result.is_ok());
        assert_eq!(observation, Some((true, true)));
        assert!(stale.session_id.is_none());
        assert_eq!(stale.output, "early/");
        assert_eq!(stale.output_omitted_bytes, 5);
        assert!(stale.error.is_none());
        assert_eq!(unreachable_tail.output, "tail");
        assert_eq!(unreachable_tail.output_omitted_bytes, 3);
        assert_eq!(
            unreachable_tail.error.as_deref(),
            Some("late capture error")
        );
        assert!(bash_runtime::get_shell(&shell.id).is_none());
        assert!(reaped && removed);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ready_initial_snapshot_returns_complete_terminal_capture() {
        let _environment = environment();
        let directory = tempfile::tempdir().unwrap();
        let owner = format!("initial-snapshot-ready-{}", uuid::Uuid::new_v4());
        let release = directory.path().join("release");
        let _cleanup = InitialProcessCleanup {
            owner: &owner,
            release: release.clone(),
        };
        let shell = initial_snapshot_fixture(&owner, directory.path()).await;
        let state = shell.polled.as_ref().unwrap();
        state.push(b"tail").await;
        state.record_error("late capture error".to_owned()).await;
        state.output.lock().await.omitted_bytes += 3;
        std::fs::write(release, b"release").unwrap();
        timeout(
            Duration::from_secs(5),
            shell.initial_handoff.as_ref().unwrap().capture_ready(),
        )
        .await
        .unwrap();
        let reaped_before_delivery = state.process_exited();
        let last = payload(result_outcome(
            &poll_initial_result(&shell, 250, None).await.unwrap(),
        ));
        let (reaped, removed) = await_initial_cleanup(&shell).await;
        assert!(!reaped_before_delivery);
        assert!(last.get("session_id").is_none());
        assert_eq!(last["status"], "error");
        assert_eq!(last["exit_code"], 7);
        assert_eq!(last["output"], "early/tail");
        assert_eq!(last["output_omitted_bytes"], 8);
        assert_eq!(last["error"], "late capture error");
        assert!(reaped && removed);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_initial_snapshot_keeps_output_cursor_until_cleanup() {
        let _environment = environment();
        let directory = tempfile::tempdir().unwrap();
        let owner = format!("initial-snapshot-cancelled-{}", uuid::Uuid::new_v4());
        let _cleanup = InitialProcessCleanup {
            owner: &owner,
            release: directory.path().join("release"),
        };
        let shell = initial_snapshot_fixture(&owner, directory.path()).await;
        let state = shell.polled.as_ref().unwrap();
        shell.cancel_initial();
        let mut delivery = InitialDelivery {
            shell: &shell,
            delivered: false,
        };
        let result = take_initial_result(&shell, None, &mut delivery, || {}).await;
        drop(delivery);
        let (reaped, removed) = await_initial_cleanup(&shell).await;
        let retained = state.take(&shell.id, None).await;
        assert!(matches!(result, Err(ToolError::Execution(_))));
        assert_eq!(retained.output, "early/");
        assert_eq!(retained.output_omitted_bytes, 5);
        assert!(reaped && removed);
    }

    #[tokio::test]
    async fn fast_completion_drains_stdout_and_stderr_before_returning_final_result() {
        let _environment = environment();
        let result = start("printf 'out'; printf 'err' >&2".into(), "fast-exec", false).await;
        assert_eq!(result["status"], "completed");
        assert_eq!(result["exit_code"], 0);
        assert!(result.get("session_id").is_none());
        let output = result["output"].as_str().unwrap();
        assert!(output.contains("out"));
        assert!(output.contains("err"));
    }

    #[tokio::test]
    async fn owned_initial_exec_records_wait_completion() {
        let _environment = environment();
        let directory = tempfile::tempdir().unwrap();
        let owner = format!("owned-initial-capture-{}", uuid::Uuid::new_v4());
        workspace_state::publish_resolved_workspace(&owner, directory.path().to_path_buf());
        let started = chrono::Utc::now();
        let resources = crate::LocalTaskResources::new(&owner, "initial-capture-run", started);
        let result = resources
            .scope(async {
                let tool = ExecCommandTool::new();
                let mut invocation = tool.invoke(
                    json!({"cmd":"exit 7", "yield_time_ms":30_000}),
                    context(&owner),
                );
                assert!(futures::poll!(invocation.as_mut()).is_pending());
                let ids = bash_runtime::uncollected_polled_shells_for_session(&owner);
                assert_eq!(ids.len(), 1);
                let shell = bash_runtime::get_shell(&ids[0]).unwrap();
                assert!(shell.initial_handoff.is_none());
                payload(
                    timeout(Duration::from_secs(5), invocation)
                        .await
                        .unwrap()
                        .unwrap(),
                )
            })
            .await;
        let finished = resources.shell_wait_activity_at(chrono::Utc::now());
        timeout(Duration::from_secs(5), resources.close_and_drain())
            .await
            .unwrap()
            .unwrap();
        assert!(result.get("session_id").is_none());
        assert_eq!(result["exit_code"], 7);
        assert!(finished.is_some_and(|finished| finished >= started));
    }

    #[tokio::test]
    async fn decision_is_checked_before_spawn_and_only_a_receipt_discharges_it() {
        let _environment = environment();
        let tmp = tempfile::tempdir().unwrap();
        let owner = format!("decision-{}", uuid::Uuid::new_v4());
        workspace_state::publish_resolved_workspace(&owner, tmp.path().to_path_buf());
        let scope = Arc::new(ExecCommandScope::headless(&owner));
        let run = |args| scope.scope(ExecCommandTool.invoke(args, context(&owner)));
        for _ in 0..2 {
            run(json!({"cmd":"true"})).await.unwrap();
        }
        assert!(scope.request_verification(&owner));
        for args in [
            json!({"cmd":"touch leak"}),
            json!({"cmd":"touch leak","assumption":{"expected":"a","alternative":"b"}}),
            json!({"cmd":"touch leak","assumption":{"claim":"different","source":"original","expected":"foo=2","alternative":"bar=3"}}),
        ] {
            assert!(matches!(
                run(args).await,
                Err(ToolError::InvalidArguments(_))
            ));
        }
        assert!(!tmp.path().join("leak").exists());
        assert_eq!(
            scope.verification_summary()["decision"]["status"],
            "pending"
        );
        assert_eq!(scope.verification_summary()["decision"]["blocked"], 3);
        assert!(scope.verification_pending(&owner));
        assert!(!scope.verification_pending("child"));
        assert!(scope.verification_summary()["checks"]
            .as_array()
            .unwrap()
            .is_empty());
        let plan = json!({"claim":"items","source":"original","expected":"count=41","alternative":"count=53"});
        assert!(
            run(json!({"cmd":"touch leak","workdir":"/outside","assumption":plan}))
                .await
                .is_err()
        );
        assert!(run(json!({"cmd":"touch leak"})).await.is_err());
        assert!(!tmp.path().join("leak").exists());
        std::fs::write(tmp.path().join("report"), "count=53\nother=1\n").unwrap();
        let check = payload(
            run(json!({"cmd":"cat report","assumption":plan}))
                .await
                .unwrap(),
        );
        let decision = &scope.verification_summary()["decision"];
        assert_eq!(decision["status"], "forecast");
        assert!(!scope.verification_pending(&owner));
        assert_eq!(decision["command_id"], check["command_id"]);
        assert_eq!(check["verification"]["status"], "contradicted");
        run(json!({"cmd":"touch delivered"})).await.unwrap();
        assert!(tmp.path().join("delivered").exists());
        assert!(!scope.request_verification(&owner));
    }

    #[tokio::test]
    async fn decision_is_root_local_and_deferring_records_no_prediction() {
        let _environment = environment();
        let owner = format!("gate-{}", uuid::Uuid::new_v4());
        let scope = Arc::new(ExecCommandScope::headless(&owner));
        for _ in 0..2 {
            scope
                .scope(ExecCommandTool.invoke(json!({"cmd":"true"}), context(&owner)))
                .await
                .unwrap();
        }
        assert!(scope.request_verification(&owner));
        scope
            .scope(ExecCommandTool.invoke(json!({"cmd":"true"}), context("child")))
            .await
            .unwrap();
        assert!(scope
            .scope(ExecCommandTool.invoke(json!({"cmd":"true"}), context(&owner)))
            .await
            .is_err());
        let r = payload(
            scope
                .scope(ExecCommandTool.invoke(
                    json!({"cmd":"true","assumption":{"defer":"no_safe_probe"}}),
                    context(&owner),
                ))
                .await
                .unwrap(),
        );
        let report = scope.verification_summary();
        assert_eq!(report["decision"]["status"], "deferred");
        assert_eq!(report["decision"]["command_id"], r["command_id"]);
        assert_eq!(report["deferred"]["reason"], "no_safe_probe");
        assert!(report["checks"].as_array().unwrap().is_empty());
        assert_eq!(scope.assumption_summary()["submitted"], 0);
        assert!(!scope.request_verification(&owner));
        scope
            .scope(ExecCommandTool.invoke(json!({"cmd":"true"}), context(&owner)))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn older_receipt_pages_are_read_only_owner_bound_and_do_not_replay_commands() {
        let _environment = environment();
        let owner = format!("archive-{}", uuid::Uuid::new_v4());
        let tmp = tempfile::tempdir().unwrap();
        workspace_state::publish_resolved_workspace(&owner, tmp.path().to_path_buf());
        let scope = Arc::new(ExecCommandScope::headless(&owner));
        std::fs::write(tmp.path().join("large"), "é".repeat(1357)).unwrap();
        let r = payload(
            scope
                .scope(ExecCommandTool.invoke(
                    json!({"cmd":"echo hit >> calls; cat large"}),
                    context(&owner),
                ))
                .await
                .unwrap(),
        );
        let id = r["command_id"].as_u64().unwrap();
        let text = r["output"].as_str().unwrap();
        assert!(scope.has_receipt_archive(&owner));
        assert!(!scope.has_receipt_archive("other"));
        assert!(scope.receipt_preview(&owner, id, "changed").is_none());
        let p = scope.receipt_preview(&owner, id, text).unwrap();
        assert_eq!(p["context_preview"]["omitted_bytes"], text.len() - 768);
        let handle = p["output_log"]["session_id"].as_str().unwrap();
        let args = json!({"session_id":handle,"command_id":id,"output_offset":0});
        let stdin = WriteStdinTool::new();
        assert!(scope
            .scope(stdin.invoke(args.clone(), context(&owner)))
            .await
            .is_err());
        let mut shown = p.clone();
        shown["command_id"] = json!(id);
        scope.record_receipt_preview(&owner, &shown);
        for who in ["other", &owner] {
            let foreign = Arc::new(ExecCommandScope::headless(who));
            assert!(foreign
                .scope(stdin.invoke(args.clone(), context(who)))
                .await
                .is_err());
        }
        assert!(scope
            .scope(stdin.invoke(args.clone(), context("other")))
            .await
            .is_err());
        assert!(scope
            .scope(stdin.invoke(
                json!({"session_id":handle,"command_id":id,"chars":"x"}),
                context(&owner)
            ))
            .await
            .is_err());
        let page = payload(
            scope
                .scope(stdin.invoke(args.clone(), context(&owner)))
                .await
                .unwrap(),
        );
        assert_eq!(page["output"], text);
        assert_eq!(page["output_log"]["next_offset"], text.len());
        assert_eq!(scope.assumption_summary()["foreground_successes"], 1);
        assert_eq!(
            std::fs::read_to_string(tmp.path().join("calls")).unwrap(),
            "hit\n"
        );
        scope.cancel();
        assert!(scope
            .scope(stdin.invoke(args, context(&owner)))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn tagged_measurement_distinguishes_counterevidence_in_logs() {
        let _environment = environment();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("facts"),
            "starting\nBAMBOO_OBSERVATION count=581\nfinished\n",
        )
        .unwrap();
        let owner = format!("measurement-{}", uuid::Uuid::new_v4());
        workspace_state::publish_resolved_workspace(&owner, dir.path().to_path_buf());
        let scope = Arc::new(ExecCommandScope::headless(&owner));
        let args = json!({"cmd":"cat facts","assumption":{"claim":"Population","source":"original","expected":"count=314","alternative":"count=581"}});
        let r = payload(
            scope
                .scope(ExecCommandTool.invoke(args, context(&owner)))
                .await
                .unwrap(),
        );
        assert_eq!(r["assumption_check"]["status"], "alternative");
        assert_eq!(r["verification"]["status"], "contradicted");
        assert_eq!(r["host_observation"]["tagged"], true);
        assert!(!scope
            .verification_summary()
            .to_string()
            .contains("Population"));
    }

    #[tokio::test]
    async fn matching_an_existing_candidate_does_not_close_a_planned_independent_measurement() {
        let _environment = environment();
        let base = tempfile::tempdir().unwrap();
        let root = base.path().canonicalize().unwrap();
        let (work, private) = (root.join("work"), root.join("private"));
        std::fs::create_dir(&work).unwrap();
        std::fs::create_dir(&private).unwrap();
        let owner = format!("behavior-{}", uuid::Uuid::new_v4());
        workspace_state::publish_resolved_workspace(&owner, work.clone());
        let scope = Arc::new(ExecCommandScope::headless(&owner));
        let recovery = crate::tools::exec_command::OutputRecovery::begin(
            &private,
            std::slice::from_ref(&work),
            &[],
            None,
            &owner,
        )
        .unwrap();
        scope.enable_output_recovery(recovery.clone());
        let run = |args| scope.scope(ExecCommandTool.invoke(args, context(&owner)));
        let plan = json!({"goal":"export","constraint":"preserve","criterion":"match","strategy":"inspect","proof":"measurement"});
        let r = payload(
            run(json!({"cmd":"printf xyz > answer","intent":plan}))
                .await
                .unwrap(),
        );
        let id = &r["host_measurements"]["candidates"][0]["candidate_id"];
        let property = json!({"candidate_id":id,"source":"specification","claim":"length","expected":"host_bytes=3","alternative":"host_bytes=4"});
        let matched = payload(
            run(json!({"cmd":"true","assumption":property}))
                .await
                .unwrap(),
        );
        assert_eq!(matched["verification"]["status"], "matched");
        assert_eq!(
            scope.verification_summary()["course"]["trigger"]["reason"],
            "missing_measurement"
        );
        assert!(scope.finish().await);
        recovery.finish("finished").unwrap();
    }

    #[tokio::test]
    async fn host_reads_admitted_bytes_and_never_promotes_stdout_or_changed_versions() {
        let _environment = environment();
        let base = tempfile::tempdir().unwrap();
        let root = base.path().canonicalize().unwrap();
        let (work, private) = (root.join("work"), root.join("private"));
        std::fs::create_dir(&work).unwrap();
        std::fs::create_dir(&private).unwrap();
        let owner = format!("behavior-{}", uuid::Uuid::new_v4());
        workspace_state::publish_resolved_workspace(&owner, work.clone());
        let scope = Arc::new(ExecCommandScope::headless(&owner));
        let recovery = crate::tools::exec_command::OutputRecovery::begin(
            &private,
            std::slice::from_ref(&work),
            &[],
            None,
            &owner,
        )
        .unwrap();
        scope.enable_output_recovery(recovery.clone());
        let run = |args| scope.scope(ExecCommandTool.invoke(args, context(&owner)));
        let first = payload(
            run(json!({"cmd": "printf '[1,2,3]' > result.json"}))
                .await
                .unwrap(),
        );
        let entry = &first["host_measurements"]["candidates"][0];
        assert!(entry.get("metrics").is_none());
        assert!(entry.get("finding").is_none());
        let id = &entry["candidate_id"];
        let plan = json!({"candidate_id":id,"source":"specification","claim":"cardinality","expected":"host_json_items=4","alternative":"host_json_items=3"});
        let measured = payload(
            run(json!({"cmd":"printf 'host_json_items=4'","assumption":plan}))
                .await
                .unwrap(),
        );
        assert_eq!(measured["verification"]["basis"], "host_candidate");
        assert_eq!(measured["verification"]["candidate_id"], *id);
        assert_eq!(measured["verification"]["metric"], "host_json_items");
        assert_eq!(measured["verification"]["status"], "contradicted");
        assert!(measured.get("host_observation").is_none());
        assert!(measured.get("host_measurements").is_none());
        let mut correct = plan.clone();
        correct["expected"] = json!("host_bytes=7");
        correct["alternative"] = json!("host_bytes=33");
        let positive = payload(
            run(json!({"cmd":"printf 'host_bytes=33'","assumption":correct}))
                .await
                .unwrap(),
        );
        assert_eq!(positive["verification"]["status"], "matched");
        let changed=payload(run(json!({"cmd":"printf '[2]' > result.json; printf 'host_json_items=4'","assumption":plan})).await.unwrap());
        assert_eq!(
            changed["assumption_check"]["reason"],
            "candidate_unavailable"
        );
        assert!(changed["host_measurements"]["candidates"][0]
            .get("json_items_change")
            .is_none());
        assert!(run(json!({"cmd":"touch leak","assumption":plan}))
            .await
            .is_err());
        assert!(!work.join("leak").exists());
        let summary = scope.verification_summary();
        assert_eq!(summary["bindings"][0]["status"], "expired");
        assert_eq!(summary["checks"][0]["premise"], "candidate_property");
        assert_eq!(
            summary["candidates"]["host_measurements"][0]["metrics"]["json_items"],
            3
        );
        assert_eq!(
            summary["candidates"]["host_measurements"][1]["json_items_change"],
            -2
        );
        assert_eq!(
            summary["candidates"]["host_measurements"][0]["binding"],
            "expired"
        );
        assert!(!summary.to_string().contains("result.json"));
        assert!(scope.finish().await);
        recovery.finish("finished").unwrap();
    }

    #[tokio::test]
    async fn course_uses_delivered_evidence_and_blocks_stale_or_unsubstantiated_changes() {
        let _environment = environment();
        let base = tempfile::tempdir().unwrap();
        let root = base.path().canonicalize().unwrap();
        let (work, private) = (root.join("work"), root.join("private"));
        std::fs::create_dir(&work).unwrap();
        std::fs::create_dir(&private).unwrap();
        let owner = format!("behavior-{}", uuid::Uuid::new_v4());
        workspace_state::publish_resolved_workspace(&owner, work.clone());
        let scope = Arc::new(ExecCommandScope::headless(&owner));
        let recovery = crate::tools::exec_command::OutputRecovery::begin(
            &private,
            std::slice::from_ref(&work),
            &[],
            None,
            &owner,
        )
        .unwrap();
        scope.enable_output_recovery(recovery.clone());
        let run = |args| scope.scope(ExecCommandTool.invoke(args, context(&owner)));
        let plan = json!({"goal":"export inventory","constraint":"private_label","criterion":"count matches original","strategy":"inspect","proof":"measurement"});
        assert!(scope.execution_guidance(&owner).unwrap().contains("intent"));
        assert!(scope.execution_guidance("child").is_none());
        assert!(
            run(json!({"cmd":"touch wrong","intent":{"criterion":"unknown"}}))
                .await
                .is_err()
        );
        assert!(run(
            json!({"cmd":"touch wrong","workdir":"/nonexistent/course-test","intent":plan})
        )
        .await
        .is_err());
        assert!(scope.verification_summary()["course"]["started"].is_null());
        let first = payload(
            run(json!({"cmd":"printf 'rows=716' > sample","intent":plan}))
                .await
                .unwrap(),
        );
        assert!(scope.execution_guidance(&owner).is_none());
        let contrast = json!({"claim":"count from independent input","source":"original","expected":"rows=715","alternative":"rows=716"});
        let mixed = json!({"claim":"two tests","source":"original","expected":"a=1 b=2","alternative":"a=3 b=4"});
        assert!(run(json!({"cmd":"touch wrong","assumption":mixed}))
            .await
            .is_err());
        let bad = payload(
            run(json!({"cmd":"cat sample","assumption":contrast}))
                .await
                .unwrap(),
        );
        assert_eq!(bad["assumption_check"]["status"], "alternative");
        scope.arm_adjustment("child");
        assert!(scope.execution_guidance(&owner).is_none());
        scope.finish_adjustment_batch(&owner);
        scope.arm_adjustment(&owner);
        let guide = scope.execution_guidance(&owner).unwrap();
        assert!(guide.contains("Host counterevidence"));
        scope.finish_adjustment_batch("child");
        let after = &bad["command_id"];
        assert!(guide.contains(&format!("adapt.after={after}")));
        let fields = ExecCommandScope::execution_fields();
        assert_eq!(fields[1].0, "adapt");
        assert!(fields[1].1["properties"]["after"].get("enum").is_none());
        assert!(!scope.request_verification(&owner));
        assert!(run(json!({"cmd":"touch wrong"})).await.is_err());
        for invalid in [
            json!({"after":first["command_id"],"action":"disclose"}),
            json!({"after":after,"action":"change","strategy":"inspect"}),
            json!({"after":after,"action":"measure"}),
        ] {
            assert!(run(json!({"cmd":"touch wrong","adapt":invalid}))
                .await
                .is_err());
        }
        assert!(!work.join("wrong").exists());
        let change = json!({"after":after,"action":"change","strategy":"compare"});
        assert!(run(
            json!({"cmd":"touch wrong","adapt":change,"workdir":"/nonexistent/course-test"})
        )
        .await
        .is_err());
        assert!(scope.verification_summary()["course"]["response"].is_null());
        let next = payload(run(json!({"cmd":"true","adapt":change})).await.unwrap());
        scope.finish_adjustment_batch(&owner);
        assert_eq!(scope.verification_summary()["course"]["unanswered"], false);
        scope.arm_adjustment(&owner);
        assert!(scope.execution_guidance(&owner).is_none());
        assert!(run(json!({"cmd":"touch wrong","adapt":change}))
            .await
            .is_err());
        let summary = scope.verification_summary();
        let c = &summary["course"];
        assert_eq!(c["plan"]["command_id"], first["command_id"]);
        assert_eq!(c["trigger"]["reason"], "counterevidence");
        assert_eq!(c["response"]["command_id"], next["command_id"]);
        assert_eq!(c["blocked"], 4);
        assert_eq!(summary["checks"].as_array().unwrap().len(), 1);
        assert!(!summary.to_string().contains("private_label"));
        assert!(scope.finish().await);
        recovery.finish("finished").unwrap();
    }

    #[tokio::test]
    async fn course_tracks_late_intent_and_only_the_current_candidate() {
        let _environment = environment();
        let base = tempfile::tempdir().unwrap();
        let root = base.path().canonicalize().unwrap();
        let (work, private) = (root.join("work"), root.join("private"));
        std::fs::create_dir(&work).unwrap();
        std::fs::create_dir(&private).unwrap();
        let owner = format!("behavior-{}", uuid::Uuid::new_v4());
        workspace_state::publish_resolved_workspace(&owner, work.clone());
        let scope = Arc::new(ExecCommandScope::headless(&owner));
        let recovery = crate::tools::exec_command::OutputRecovery::begin(
            &private,
            std::slice::from_ref(&work),
            &[],
            None,
            &owner,
        )
        .unwrap();
        scope.enable_output_recovery(recovery.clone());
        let plan = json!({"goal":"export","constraint":"retain originals","criterion":"inventory complete","strategy":"incremental","proof":"behavior"});
        let run = |args| scope.scope(ExecCommandTool.invoke(args, context(&owner)));
        run(json!({"cmd":"true","service":true,"intent":plan}))
            .await
            .unwrap();
        assert!(scope.verification_summary()["course"]["started"].is_null());
        run(json!({"cmd":"true"})).await.unwrap();
        assert!(scope.execution_guidance(&owner).unwrap().contains("intent"));
        let delivered = payload(
            run(json!({"cmd":"printf abc > candidate","intent":plan}))
                .await
                .unwrap(),
        );
        run(json!({"cmd":"rm candidate","assumption":{"defer":"settled"}}))
            .await
            .unwrap();
        scope.arm_adjustment(&owner);
        assert!(scope.execution_guidance(&owner).is_none());
        run(json!({"cmd":"printf xyz > candidate","assumption":{"defer":"no_safe_probe"}}))
            .await
            .unwrap();
        scope.arm_adjustment(&owner);
        assert!(scope.execution_guidance(&owner).is_none());
        let summary = scope.verification_summary();
        assert_eq!(
            summary["course"]["plan"]["command_id"],
            delivered["command_id"]
        );
        assert!(summary["course"]["trigger"].is_null());
        assert!(scope.finish().await);
        recovery.finish("finished").unwrap();
    }

    #[tokio::test]
    async fn course_clears_expiry_only_after_all_suites_are_rechecked_before_arming() {
        let _environment = environment();
        let base = tempfile::tempdir().unwrap();
        let root = base.path().canonicalize().unwrap();
        let (work, private) = (root.join("work"), root.join("private"));
        std::fs::create_dir(&work).unwrap();
        std::fs::create_dir(&private).unwrap();
        let owner = format!("behavior-{}", uuid::Uuid::new_v4());
        workspace_state::publish_resolved_workspace(&owner, work.clone());
        let scope = Arc::new(ExecCommandScope::headless(&owner));
        let recovery = crate::tools::exec_command::OutputRecovery::begin(
            &private,
            std::slice::from_ref(&work),
            &[],
            None,
            &owner,
        )
        .unwrap();
        scope.enable_output_recovery(recovery.clone());
        let run = |args| scope.scope(ExecCommandTool.invoke(args, context(&owner)));
        let plan = json!({"goal":"export","constraint":"no overwrite","criterion":"readable","strategy":"compare","proof":"behavior"});
        run(json!({"cmd":"printf 374 > sample","intent":plan}))
            .await
            .unwrap();
        let check = |suite: &str| json!({"cmd":"printf 'BAMBOO_ACCEPTANCE n=%s' \"$(cat sample)\"","acceptance":{"suite":suite,"source":"original","expected":"n=374"}});
        for suite in ["a", "b"] {
            assert_eq!(
                payload(run(check(suite)).await.unwrap())["behavior"]["outcome"],
                "passed"
            );
        }
        let changed = payload(run(json!({"cmd":"printf x > secondary"})).await.unwrap());
        assert_eq!(changed["behavior"]["outcome"], "recheck");
        run(check("a")).await.unwrap();
        assert_eq!(
            scope.verification_summary()["course"]["trigger"]["reason"],
            "behavior_expired"
        );
        run(check("b")).await.unwrap();
        scope.arm_adjustment(&owner);
        assert!(scope.execution_guidance(&owner).is_none());
        assert!(scope.verification_summary()["course"]["trigger"].is_null());
        assert!(scope.finish().await);
        recovery.finish("finished").unwrap();
    }

    #[tokio::test]
    async fn course_does_not_require_an_unsafe_probe_or_bind_an_untracked_scope() {
        let _environment = environment();
        let base = tempfile::tempdir().unwrap();
        let root = base.path().canonicalize().unwrap();
        let (work, private) = (root.join("work"), root.join("private"));
        std::fs::create_dir(&work).unwrap();
        std::fs::create_dir(&private).unwrap();
        let owner = format!("behavior-{}", uuid::Uuid::new_v4());
        workspace_state::publish_resolved_workspace(&owner, work.clone());
        let scope = Arc::new(ExecCommandScope::headless(&owner));
        let recovery = crate::tools::exec_command::OutputRecovery::begin(
            &private,
            std::slice::from_ref(&work),
            &[],
            None,
            &owner,
        )
        .unwrap();
        scope.enable_output_recovery(recovery.clone());
        let plan = json!({"goal":"record","constraint":"read only","criterion":"item count","strategy":"compare","proof":"behavior"});
        let args = json!({"cmd":"touch proposed","intent":plan});
        assert!(scope
            .scope(ExecCommandTool.invoke(args.clone(), context("child")))
            .await
            .is_err());
        let plain = Arc::new(ExecCommandScope::headless(&owner));
        assert!(plain
            .scope(ExecCommandTool.invoke(args.clone(), context(&owner)))
            .await
            .is_err());
        assert!(plain.execution_guidance(&owner).is_none());
        scope
            .scope(ExecCommandTool.invoke(args, context(&owner)))
            .await
            .unwrap();
        for _ in 0..2 {
            scope
                .scope(ExecCommandTool.invoke(
                    json!({"cmd":"true","assumption":{"defer":"no_safe_probe"}}),
                    context(&owner),
                ))
                .await
                .unwrap();
            scope.arm_adjustment(&owner);
            assert!(scope.execution_guidance(&owner).is_none());
        }
        assert!(scope.verification_summary()["course"]["trigger"].is_null());
        assert!(scope.finish().await);
        recovery.finish("finished").unwrap();
    }

    #[tokio::test]
    async fn behavior_tracks_actual_cases_across_candidate_replacement_and_poll() {
        let _environment = environment();
        let base = tempfile::tempdir().unwrap();
        let root = base.path().canonicalize().unwrap();
        let (work, private) = (root.join("work"), root.join("private"));
        std::fs::create_dir(&work).unwrap();
        std::fs::create_dir(&private).unwrap();
        let owner = format!("behavior-{}", uuid::Uuid::new_v4());
        workspace_state::publish_resolved_workspace(&owner, work.clone());
        let scope = Arc::new(ExecCommandScope::headless(&owner));
        let recovery = crate::tools::exec_command::OutputRecovery::begin(
            &private,
            std::slice::from_ref(&work),
            &[],
            None,
            &owner,
        )
        .unwrap();
        scope.enable_output_recovery(recovery.clone());
        let run = |args| async {
            payload(
                scope
                    .scope(ExecCommandTool.invoke(args, context(&owner)))
                    .await
                    .unwrap(),
            )
        };
        run(json!({"cmd":"printf 374 > result"})).await;
        let probe = json!({"cmd":r#"echo checking; sleep 1; printf 'BAMBOO_ACCEPTANCE {"private_key":%s}\n' "$(cat result)""#,"acceptance":{"suite":"sample","source":"specification","expected":"private_key=374"}});
        let first = run(probe.clone()).await;
        assert_eq!(first["behavior"]["outcome"], "passed");
        let update = run(json!({"cmd":"printf 107 > result"})).await;
        assert_eq!(update["behavior"]["outcome"], "recheck");
        let mut yielding = probe.clone();
        yielding["yield_time_ms"] = json!(250);
        let start = run(yielding).await;
        assert_eq!(start["status"], "running");
        let args = json!({"session_id":start["session_id"], "command_id":start["command_id"],"chars":"","yield_time_ms":5000});
        let last = payload(
            scope
                .scope(WriteStdinTool::new().invoke(args, context(&owner)))
                .await
                .unwrap(),
        );
        assert_eq!(last["behavior"]["outcome"], "regressed");
        assert_eq!(last["behavior"]["previous"], first["command_id"]);
        let summary = scope.verification_summary();
        assert_eq!(summary["behavior"]["checks"][0]["binding"], "expired");
        assert_eq!(summary["behavior"]["checks"][1]["binding"], "same_snapshot");
        assert!(!summary.to_string().contains("private_key"));
        assert!(!summary.to_string().contains("sample"));
        assert!(scope.finish().await);
        scope.cancel();
        assert_eq!(
            scope.verification_summary()["behavior"]["checks"][1]["binding"],
            "unavailable"
        );
        recovery.finish("finished").unwrap();
    }

    #[tokio::test]
    async fn host_observation_reads_one_field_out_of_a_complete_report() {
        let _environment = environment();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("facts"), "count=6712751347913\nmissing=2\n").unwrap();
        let owner = format!("observation-{}", uuid::Uuid::new_v4());
        workspace_state::publish_resolved_workspace(&owner, dir.path().to_path_buf());
        let scope = Arc::new(ExecCommandScope::headless(&owner));
        let args = json!({"cmd":"cat facts", "assumption":{"claim":"Inventory size","source":"original","expected":"count=6712751347913","alternative":"count=351"}});
        let r = payload(
            scope
                .scope(ExecCommandTool.invoke(args, context(&owner)))
                .await
                .unwrap(),
        );
        assert_eq!(r["assumption_check"]["status"], "expected");
        assert_eq!(r["verification"]["basis"], "structured_field");
        assert_eq!(r["host_observation"]["fields"], 2);
        assert_eq!(r["verification"]["status"], "matched");
        let report = scope.verification_summary();
        assert_eq!(report["observations"][0], r["host_observation"]);
        assert!(!report.to_string().contains("6712751347913"));
        assert!(!report.to_string().contains("Inventory size"));
    }

    #[tokio::test]
    async fn counterevidence_requires_a_later_match_on_a_stable_current_output() {
        let _environment = environment();
        let base = tempfile::tempdir().unwrap();
        let root = base.path().canonicalize().unwrap();
        let (work, private) = (root.join("work"), root.join("private"));
        std::fs::create_dir(&work).unwrap();
        std::fs::create_dir(&private).unwrap();
        std::fs::write(work.join("facts"), "size=987").unwrap();
        std::fs::write(work.join("opposite"), "size=654").unwrap();
        let owner = format!("version-{}", uuid::Uuid::new_v4());
        workspace_state::publish_resolved_workspace(&owner, work.clone());
        let scope = Arc::new(ExecCommandScope::headless(&owner));
        let recovery = crate::tools::exec_command::OutputRecovery::begin(
            &private,
            std::slice::from_ref(&work),
            &[],
            None,
            &owner,
        )
        .unwrap();
        scope.enable_output_recovery(recovery.clone());
        let run = |args| scope.scope(ExecCommandTool.invoke(args, context(&owner)));
        let initial = json!({"source":"original","claim":"private premise","expected":"size=654","alternative":"size=987"});
        let corrected = json!({"source":"original","claim":"private premise","expected":"size=987","alternative":"size=654"});
        let gaps = || scope.verification_summary()["counterevidence"].clone();
        let first = payload(
            run(json!({"cmd":"cat facts","assumption":initial}))
                .await
                .unwrap(),
        );
        assert_eq!(first["assumption_check"]["status"], "alternative");
        scope.finish_adjustment_batch(&owner);
        let guidance = scope.execution_guidance(&owner).unwrap();
        assert!(guidance.contains("Host counterevidence"));
        assert_eq!(scope.execution_guidance(&owner), Some(guidance));
        assert!(scope.execution_guidance("child").is_none());
        assert_eq!(gaps()["assessment"], "needs_verification");
        assert_eq!(gaps()["items"][0]["command_id"], first["command_id"]);
        run(json!({"cmd":"cat facts","assumption":corrected}))
            .await
            .unwrap();
        scope.finish_adjustment_batch(&owner);
        assert_eq!(gaps()["items"][0]["status"], "unbound");
        assert!(scope.execution_guidance(&owner).is_none());
        run(json!({"cmd":"printf draft > result"})).await.unwrap();
        scope.finish_adjustment_batch(&owner);
        let second = payload(
            run(json!({"cmd":"cat opposite","assumption":corrected}))
                .await
                .unwrap(),
        );
        scope.finish_adjustment_batch(&owner);
        assert_eq!(second["assumption_check"]["status"], "alternative");
        assert_eq!(gaps()["unresolved"], 2);
        let matched = payload(
            run(json!({"cmd":"cat < facts","assumption":corrected}))
                .await
                .unwrap(),
        );
        scope.finish_adjustment_batch(&owner);
        let report = gaps();
        assert_eq!(report["assessment"], "revalidated");
        assert_eq!(
            report["items"][0]["recheck_command_id"],
            matched["command_id"]
        );
        assert_eq!(report["items"][0]["correction"], "reversed");
        assert_eq!(report["items"][1]["correction"], "repeated");
        assert_eq!(report["unresolved"], 0);
        assert!(!report.to_string().contains("private premise"));
        assert!(scope.execution_guidance(&owner).is_none());
        run(json!({"cmd":"printf revision > result"}))
            .await
            .unwrap();
        scope.finish_adjustment_batch(&owner);
        assert_eq!(gaps()["items"][0]["status"], "expired");
        assert_eq!(gaps()["unresolved"], 2);
        assert!(scope
            .execution_guidance(&owner)
            .unwrap()
            .contains("Host counterevidence"));
        assert!(scope.finish().await);
        scope.cancel();
        assert_eq!(gaps()["items"][0]["status"], "unavailable");
        assert_eq!(gaps()["assessment"], "needs_verification");
        recovery.finish("finished").unwrap();
    }

    #[tokio::test]
    async fn host_observation_replacement_expires_previous_check_and_records_lost_keys() {
        let _environment = environment();
        let base = tempfile::tempdir().unwrap();
        let root = base.path().canonicalize().unwrap();
        let (work, private) = (root.join("work"), root.join("private"));
        std::fs::create_dir(&work).unwrap();
        std::fs::create_dir(&private).unwrap();
        let owner = format!("version-{}", uuid::Uuid::new_v4());
        workspace_state::publish_resolved_workspace(&owner, work.clone());
        let scope = Arc::new(ExecCommandScope::headless(&owner));
        let recovery = crate::tools::exec_command::OutputRecovery::begin(
            &private,
            std::slice::from_ref(&work),
            &[],
            None,
            &owner,
        )
        .unwrap();
        scope.enable_output_recovery(recovery.clone());
        let mut replies = vec![];
        for cmd in [
            r#"printf '{"blue":22,"gray":56}' > result"#,
            "test -s result",
            r#"printf '{"blue":22}' > result"#,
        ] {
            replies.push(payload(
                scope
                    .scope(ExecCommandTool.invoke(json!({"cmd":cmd}), context(&owner)))
                    .await
                    .unwrap(),
            ));
        }
        assert_eq!(replies[1]["verification"]["status"], "matched");
        assert_eq!(
            replies[2]["candidate_update"]["changes"][0]["delta"]["removed"],
            1
        );
        let state = scope.verification_summary();
        assert_eq!(state["bindings"][0]["status"], "expired");
        assert_eq!(state["bindings"][0]["command_id"], replies[1]["command_id"]);
        assert_eq!(state["candidates"]["versions"][1]["replaces"], 1);
        assert!(!state.to_string().contains("gray"));
        assert!(!state.to_string().contains("private"));
        assert!(scope.finish().await);
        assert_eq!(
            scope.verification_summary()["bindings"][0]["status"],
            "expired"
        );
        scope.cancel();
        let interrupted = scope.verification_summary();
        assert_eq!(interrupted["bindings"][0]["status"], "unavailable");
        let retained = &interrupted["candidates"];
        assert_eq!(retained["versions"], state["candidates"]["versions"]);
        assert_eq!(retained["snapshot"]["complete"], false);
        assert_eq!(retained["snapshot"]["current"], json!([]));
        assert_eq!(
            retained["snapshot"]["epoch"],
            state["candidates"]["snapshot"]["epoch"]
        );
        assert_eq!(retained["host_measurements"].as_array().unwrap().len(), 2);
        for i in 0..2 {
            let fact = &retained["host_measurements"][i];
            let prior = &state["candidates"]["host_measurements"][i];
            assert_eq!(fact["binding"], "unavailable");
            assert_eq!(fact["metrics"], prior["metrics"]);
            assert_eq!(fact["observed_after"], prior["observed_after"]);
            assert_eq!(
                fact["acceptance"]["verdict"],
                prior["acceptance"]["verdict"]
            );
            assert!(fact["acceptance"]["current_verdict"].is_null());
        }
        assert!(!retained.to_string().contains("gray"));
        assert!(!retained.to_string().contains("private"));
        recovery.finish("finished").unwrap();
        assert!(std::fs::read_dir(private).unwrap().next().is_none());
    }

    #[tokio::test]
    async fn host_observation_skips_poisoned_reports_and_never_invents_a_forecast() {
        let _environment = environment();
        let dir = tempfile::tempdir().unwrap();
        let owner = format!("observed-{}", uuid::Uuid::new_v4());
        workspace_state::publish_resolved_workspace(&owner, dir.path().to_path_buf());
        std::fs::write(dir.path().join("reading"), "water=73\nwind=8\n").unwrap();
        let scope = Arc::new(ExecCommandScope::headless(&owner));
        for (cmd, verdict) in [
            ("cat reading; exit 7", "inconclusive"),
            ("cat reading reading", "inconclusive"),
            ("printf 'water=73\\n'", "shared_literal"),
            ("cat reading", "alternative"),
        ] {
            let args =
                json!({"cmd":cmd, "assumption":{"expected":"water=91","alternative":"water=73"}});
            let r = payload(
                scope
                    .scope(ExecCommandTool.invoke(args, context(&owner)))
                    .await
                    .unwrap(),
            );
            assert_eq!(r["assumption_check"]["status"], verdict);
            assert_eq!(
                r.get("host_observation").is_none(),
                verdict == "inconclusive"
            );
        }
        let truncated = json!({"cmd":"cat reading","max_output_tokens":2,"assumption":{"expected":"water=73","alternative":"water=91"}});
        let short = payload(
            scope
                .scope(ExecCommandTool.invoke(truncated, context(&owner)))
                .await
                .unwrap(),
        );
        assert_eq!(short["assumption_check"]["status"], "inconclusive");
        assert!(short.get("host_observation").is_none());
        let args = json!({"cmd":"cat reading"});
        let plain = payload(
            scope
                .scope(ExecCommandTool.invoke(args.clone(), context(&owner)))
                .await
                .unwrap(),
        );
        assert!(plain.get("verification").is_none());
        assert_eq!(plain["host_observation"]["same_values"], true);
        std::fs::write(dir.path().join("reading"), "water=91\nwind=8\n").unwrap();
        let changed = payload(
            scope
                .scope(ExecCommandTool.invoke(args, context(&owner)))
                .await
                .unwrap(),
        );
        assert_eq!(changed["host_observation"]["same_values"], false);
        assert_eq!(
            changed["host_observation"]["same_keys_as"],
            plain["command_id"]
        );
        let fresh = ExecCommandScope::headless(&owner).verification_summary();
        assert_eq!(fresh["observations"], json!([]));
        assert_eq!(fresh["bindings"], json!([]));
    }

    #[tokio::test]
    async fn prospective_assumption_uses_real_output_and_keeps_the_exit_status() {
        let _environment = environment();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("fact"), "northern\n").unwrap();
        let owner = format!("observation-{}", uuid::Uuid::new_v4());
        workspace_state::publish_resolved_workspace(&owner, dir.path().to_path_buf());
        let scope = Arc::new(ExecCommandScope::headless(&owner));
        for (cmd, expected, alternative, verdict, code) in [
            ("cat fact", "northern", "southern", "expected", 0),
            ("cat fact", "southern", "northern", "alternative", 0),
            ("cat fact", "eastern", "western", "neither", 0),
            (
                "cat fact; exit 5",
                "northern",
                "southern",
                "inconclusive",
                5,
            ),
            (
                "printf northern",
                "northern",
                "southern",
                "shared_literal",
                0,
            ),
        ] {
            let args =
                json!({"cmd":cmd,"assumption":{"expected":expected,"alternative":alternative}});
            let result = payload(
                scope
                    .scope(ExecCommandTool.invoke(args, context(&owner)))
                    .await
                    .unwrap(),
            );
            assert_eq!(result["assumption_check"]["status"], verdict);
            let status = match verdict {
                "expected" => "matched",
                "alternative" => "contradicted",
                _ => "inconclusive",
            };
            assert_eq!(result["verification"]["status"], status, "{verdict}");
            assert_eq!(
                result["verification"]["guidance"].is_string(),
                status == "inconclusive"
            );
            let report = scope.verification_summary();
            assert_eq!(
                report["checks"].as_array().unwrap().last().unwrap(),
                &result["verification"]
            );
            assert_eq!(result["exit_code"], code);
            assert_eq!(result["output"].as_str().unwrap().trim(), "northern");
            assert!(result.get("assumption_request").is_none());
        }
        for cmd in ["cat fact fact", "true", "cat fact; printf '%10000s' x"] {
            let args = json!({"cmd":cmd,"max_output_tokens":10,"assumption":{"expected":"northern","alternative":"southern"}});
            let result = payload(
                scope
                    .scope(ExecCommandTool.invoke(args, context(&owner)))
                    .await
                    .unwrap(),
            );
            assert_eq!(result["assumption_check"]["status"], "inconclusive");
        }
        assert_eq!(
            scope.assumption_summary(),
            json!({"submitted":8,"foreground_successes":7,"expected":1,"alternative":1,"shared_literal":1,"neither":1,"inconclusive":4,"prompted":false})
        );
    }

    #[tokio::test]
    async fn invalid_contrasts_never_start_the_command() {
        let _environment = environment();
        let directory = tempfile::tempdir().unwrap();
        let owner = format!("invalid-{}", uuid::Uuid::new_v4());
        workspace_state::publish_resolved_workspace(&owner, directory.path().to_path_buf());
        for expected in ["", "x", " y", "y\nz", &"a".repeat(129)] {
            let args =
                json!({"cmd":"touch marker","assumption":{"expected":expected,"alternative":"x"}});
            assert!(matches!(
                ExecCommandTool.invoke(args, context(&owner)).await,
                Err(ToolError::InvalidArguments(_))
            ));
        }
        for args in [
            json!({"cmd":"touch marker","assumption":null}),
            json!({"cmd":"touch marker","assumption":{"defer":"bad"}}),
            json!({"cmd":"touch marker","assumption":{"expected":"p","alternative":"q","claim":" "}}),
            json!({"cmd":"touch marker","assumption":{"expected":"p","alternative":"q","defer":"settled"}}),
            json!({"cmd":"touch marker","assumption":["x","y"]}),
            json!([
                ["x", "y"],
                "touch marker",
                false,
                null,
                null,
                null,
                false,
                false
            ]),
        ] {
            assert!(matches!(
                ExecCommandTool.invoke(args, context(&owner)).await,
                Err(ToolError::InvalidArguments(_))
            ));
        }
        for flag in ["service", "interactive"] {
            let args = json!({"cmd":"touch marker", (flag):true,"assumption":{"expected":"y","alternative":"x"}});
            assert!(matches!(
                ExecCommandTool.invoke(args, context(&owner)).await,
                Err(ToolError::InvalidArguments(_))
            ));
        }
        assert!(!directory.path().join("marker").exists());
    }

    #[tokio::test]
    async fn root_records_actual_predicates_without_forecasts() {
        let _environment = environment();
        let directory = tempfile::tempdir().unwrap();
        let owner = format!("evidence-{}", uuid::Uuid::new_v4());
        workspace_state::publish_resolved_workspace(&owner, directory.path().to_path_buf());
        let scope = Arc::new(ExecCommandScope::headless(&owner));
        std::fs::write(directory.path().join("first"), "north").unwrap();
        std::fs::write(directory.path().join("second"), "south").unwrap();
        for (cmd, status, exit) in [
            ("test -f first", "matched", 0),
            ("cmp first second", "contradicted", 1),
            ("cmp first missing", "inconclusive", 2),
        ] {
            let r = payload(
                scope
                    .scope(ExecCommandTool.invoke(json!({"cmd":cmd}), context(&owner)))
                    .await
                    .unwrap(),
            );
            assert_eq!(r["exit_code"], exit);
            assert_eq!(r["verification"]["status"], status);
            assert_eq!(r["verification"]["command_id"], r["command_id"]);
        }
        for (who, cmd) in [
            ("other", "test -f file"),
            (&owner, "test -f missing || true"),
            (&owner, "echo matched"),
        ] {
            let r = payload(
                scope
                    .scope(ExecCommandTool.invoke(json!({"cmd":cmd}), context(who)))
                    .await
                    .unwrap(),
            );
            assert!(r.get("verification").is_none());
        }
        let r=payload(scope.scope(ExecCommandTool.invoke(json!({"cmd":"cat first","assumption":{"claim":"Dominant direction","source":"original","expected":"east","alternative":"north"}}),context(&owner))).await.unwrap());
        assert_eq!(r["assumption_check"]["status"], "alternative");
        assert_eq!(r["verification"]["status"], "contradicted");
        let summary = scope.verification_summary();
        let checks = summary["checks"].as_array().unwrap();
        assert_eq!(checks.len(), 4);
        assert_eq!(checks[1]["premise"], "files_equal");
        assert_eq!(checks[3]["declared_source"], "original");
        assert!(!summary.to_string().contains("north"));
        assert!(!summary.to_string().contains("Dominant"));
        assert!(!scope.request_verification(&owner));
    }

    #[tokio::test]
    async fn prompt_for_contrast_is_scoped_and_once_only() {
        let _environment = environment();
        let owner = format!("contrast-{}", uuid::Uuid::new_v4());
        let scope = Arc::new(ExecCommandScope::headless(&owner));
        for (who, cmd, prompt) in [
            ("unrelated", "true", false),
            (&owner, "false", false),
            (&owner, "true", false),
            (&owner, "true", true),
            (&owner, "true", false),
        ] {
            let result = payload(
                scope
                    .scope(ExecCommandTool.invoke(json!({"cmd":cmd}), context(who)))
                    .await
                    .unwrap(),
            );
            assert_eq!(result.get("assumption_request").is_some(), prompt);
        }
    }

    #[tokio::test]
    async fn exec_command_runs_in_an_authorized_workspace_subdirectory() {
        let _environment = environment();
        let directory = tempfile::tempdir().unwrap();
        let nested = directory.path().join("nested");
        std::fs::create_dir(&nested).unwrap();
        let owner = format!("workdir-process-{}", uuid::Uuid::new_v4());
        workspace_state::publish_resolved_workspace(&owner, directory.path().to_path_buf());
        let result = payload(
            ExecCommandTool::new()
                .invoke(
                    json!({"cmd":"pwd","workdir":"nested","yield_time_ms":2000}),
                    context(&owner),
                )
                .await
                .unwrap(),
        );
        assert_eq!(result["status"], "completed");
        assert_eq!(result["exit_code"], 0);
        assert_eq!(
            result["output"].as_str().unwrap().trim(),
            nested.canonicalize().unwrap().to_str().unwrap()
        );
    }

    #[tokio::test]
    async fn silent_command_advisory_keeps_the_real_process_and_final_handle() {
        let _environment = environment();
        let directory = tempfile::tempdir().unwrap();
        let owner = format!("quiet-command-{}", uuid::Uuid::new_v4());
        let release = directory.path().join("release");
        let _cleanup = InitialProcessCleanup {
            owner: &owner,
            release: release.clone(),
        };
        workspace_state::publish_resolved_workspace(&owner, directory.path().to_path_buf());
        let first = start(
            "fixture_dir=$(pwd -P); remaining=3000; while [ -d \"$fixture_dir\" ] && [ ! -f release ] && [ \"$remaining\" -gt 0 ]; do remaining=$((remaining - 1)); sleep 0.01; done; printf tail; exit 7".into(),
            &owner,
            true,
        ).await;
        let id = first["session_id"].as_str().unwrap();
        assert!(first["polling"].get("advisory").is_none());
        let shell = bash_runtime::get_shell(id).unwrap();
        let state = shell.polled.as_ref().unwrap();
        // Age only the diagnostic clock; the real gated process supplies
        // the terminal result.
        {
            let mut output = state.output.lock().await;
            output.started_at = Instant::now() - QUIET_POLL_DIAGNOSIS_AFTER;
            output.last_output_at = output.started_at;
        }
        for index in 1..=QUIET_POLL_DIAGNOSIS_READOUTS {
            let result = payload(
                WriteStdinTool::new()
                    .invoke(
                        json!({"session_id":id,"chars":"","yield_time_ms":250}),
                        context(&owner),
                    )
                    .await
                    .unwrap(),
            );
            assert_eq!(result["status"], "running");
            assert_eq!(result["session_id"], id);
            assert_eq!(result["polling"]["exit_observed"], false);
            assert!(result.get("exit_code").is_none());
            assert_eq!(
                result["polling"]["advisory"].as_str(),
                (index == QUIET_POLL_ADVISORY_POLLS).then_some(QUIET_POLL_ADVISORY),
            );
        }
        assert!(!state.is_complete().await);
        assert!(bash_runtime::get_shell(id).is_some());
        let last_running = payload(poll_result(&shell, 0, None, None).await);
        assert!(last_running["polling"].get("advisory").is_none());
        assert_eq!(last_running["polling"]["state"], "needs_diagnosis");
        assert_eq!(last_running["polling"]["terminal_result_ttl_ms"], 300_000);
        // Input and EOF interrupt both streaks even when the command makes
        // no stdout/stderr response.
        for request in [
            json!({"session_id":id,"chars":"probe","yield_time_ms":250}),
            json!({"session_id":id,"eof":true,"yield_time_ms":250}),
        ] {
            let after_input = payload(
                WriteStdinTool::new()
                    .invoke(request, context(&owner))
                    .await
                    .unwrap(),
            );
            assert_eq!(after_input["status"], "running");
            assert_eq!(after_input["polling"]["consecutive_empty_readouts"], 1);
            assert!(after_input["polling"].get("advisory").is_none());
            let output = state.output.lock().await;
            assert_eq!(output.consecutive_empty_polls, 0);
        }
        std::fs::write(release, b"release").unwrap();
        let terminal = poll(id, &owner).await;
        assert_eq!(terminal["status"], "completed");
        assert_eq!(terminal["output"], "tail");
        assert_eq!(terminal["exit_code"], 7);
        assert!(terminal.get("session_id").is_none());
        assert!(terminal.get("polling").is_none());
        assert!(bash_runtime::get_shell(id).is_none());
    }

    #[tokio::test]
    async fn short_poll_keeps_its_deadline_after_diagnosis() {
        use crate::tools::write_stdin::{continue_empty_poll, defer_empty_poll_advisory};

        let _environment = environment();
        let directory = tempfile::tempdir().unwrap();
        let owner = format!("short-quiet-poll-{}", uuid::Uuid::new_v4());
        let release = directory.path().join("release");
        let _cleanup = InitialProcessCleanup {
            owner: &owner,
            release: release.clone(),
        };
        workspace_state::publish_resolved_workspace(&owner, directory.path().to_path_buf());
        let first = start(
            "while [ ! -f release ]; do sleep 0.01; done; printf tail".into(),
            &owner,
            false,
        )
        .await;
        let id = first["session_id"].as_str().unwrap();
        let args = json!({"session_id": id, "yield_time_ms": 250});
        let ctx = context(&owner);
        let ToolOutcome::Completed(mut initial) =
            defer_empty_poll_advisory(WriteStdinTool::new().invoke(args.clone(), ctx.clone()))
                .await
                .unwrap()
        else {
            panic!("expected an ordinary empty poll");
        };
        let mut signal: Value = serde_json::from_str(&initial.result).unwrap();
        signal["polling"]["state"] = json!("needs_diagnosis");
        initial.result = signal.to_string();

        let completed = timeout(
            Duration::from_secs(2),
            continue_empty_poll(
                &owner,
                &ctx.tool_call_id,
                &args,
                initial,
                Duration::from_millis(250),
                Duration::from_secs(90),
            ),
        )
        .await
        .expect("the requested short wait has already elapsed");
        let result = payload(completed);
        assert_eq!(result["status"], "running");
        assert_eq!(result["session_id"], id);
        assert_eq!(result["output"], "");
    }

    #[tokio::test]
    async fn requested_long_poll_waits_for_exit_on_the_first_empty_read() {
        let _environment = environment();
        let directory = tempfile::tempdir().unwrap();
        let owner = format!("first-long-poll-{}", uuid::Uuid::new_v4());
        let release = directory.path().join("release");
        let _cleanup = InitialProcessCleanup {
            owner: &owner,
            release: release.clone(),
        };
        workspace_state::publish_resolved_workspace(&owner, directory.path().to_path_buf());
        let first = start(
            "while [ ! -f release ]; do sleep 0.01; done; printf tail; exit 7".into(),
            &owner,
            false,
        )
        .await;
        let id = first["session_id"].as_str().unwrap();
        let args = json!({"session_id": id, "yield_time_ms": 250});
        let call_ctx = context(&owner);
        let ToolOutcome::Completed(previous) =
            crate::tools::write_stdin::defer_empty_poll_advisory(
                WriteStdinTool::new().invoke(args, call_ctx.clone()),
            )
            .await
            .unwrap()
        else {
            panic!("exec sessions must return ordinary completed tool calls");
        };
        let running: Value = serde_json::from_str(&previous.result).unwrap();
        assert_eq!(running["polling"]["state"], "waiting");
        let args = json!({"session_id": id, "yield_time_ms": 60_000});
        let mut continued = std::pin::pin!(crate::tools::write_stdin::continue_empty_poll(
            &owner,
            &call_ctx.tool_call_id,
            &args,
            previous,
            Duration::from_secs(30),
            Duration::from_secs(90),
        ));
        assert!(futures::poll!(continued.as_mut()).is_pending());
        std::fs::write(release, b"release").unwrap();
        let terminal = payload(timeout(Duration::from_secs(5), continued).await.unwrap());
        assert_eq!(terminal["status"], "completed");
        assert_eq!(terminal["output"], "tail");
        assert_eq!(terminal["exit_code"], 7);
        assert!(terminal.get("session_id").is_none());
    }

    #[tokio::test]
    async fn longer_wait_delivers_the_third_quiet_advisory_once() {
        use crate::tools::write_stdin::{continue_empty_poll, defer_empty_poll_advisory};

        let _environment = environment();
        let directory = tempfile::tempdir().unwrap();
        let owner = format!("continued-quiet-poll-{}", uuid::Uuid::new_v4());
        let release = directory.path().join("release");
        let _cleanup = InitialProcessCleanup {
            owner: &owner,
            release: release.clone(),
        };
        workspace_state::publish_resolved_workspace(&owner, directory.path().to_path_buf());
        let first = start(
            "while [ ! -f release ]; do sleep 0.01; done; printf tail; exit 7".into(),
            &owner,
            false,
        )
        .await;
        assert!(first["polling"].get("advisory").is_none());
        let id = first["session_id"].as_str().unwrap();
        let tool = WriteStdinTool::new();
        for index in 1..=4 {
            let mut call_ctx = context(&owner);
            call_ctx.tool_call_id = Arc::from(format!("quiet-{index}"));
            let initial = json!({"session_id": id, "yield_time_ms": 250});
            let ToolOutcome::Completed(previous) =
                defer_empty_poll_advisory(tool.invoke(initial.clone(), call_ctx.clone()))
                    .await
                    .unwrap()
            else {
                panic!("exec sessions must return ordinary completed tool calls");
            };
            let first_read: Value = serde_json::from_str(&previous.result).unwrap();
            assert_eq!(first_read["status"], "running");
            assert!(first_read["polling"].get("advisory").is_none());

            let continued = json!({"session_id": id, "yield_time_ms": 60_000});
            let (arguments, elapsed, remaining) = if index == 1 {
                (
                    &initial,
                    Duration::from_millis(250),
                    Duration::from_secs(90),
                )
            } else {
                // Virtualize the elapsed first wait, then take the second
                // real readout with a short remaining tool budget.
                (
                    &continued,
                    Duration::from_secs(30),
                    Duration::from_millis(10),
                )
            };
            let delivered = payload(
                continue_empty_poll(
                    &owner,
                    &call_ctx.tool_call_id,
                    arguments,
                    previous,
                    elapsed,
                    remaining,
                )
                .await,
            );
            assert_eq!(delivered["session_id"], id);
            assert_eq!(delivered["status"], "running");
            assert_eq!(delivered["output"], "");
            assert_eq!(delivered["polling"]["exit_observed"], false);
            assert_eq!(
                delivered["polling"]["advisory"].as_str(),
                (index == QUIET_POLL_ADVISORY_POLLS).then_some(QUIET_POLL_ADVISORY),
            );
            assert_eq!(
                delivered["polling"]["consecutive_empty_readouts"].as_u64(),
                Some(2 * index as u64),
            );
        }
        std::fs::write(release, b"release").unwrap();
        let terminal = poll(id, &owner).await;
        assert_eq!(terminal["status"], "completed");
        assert_eq!(terminal["output"], "tail");
        assert_eq!(terminal["exit_code"], 7);
        assert!(terminal.get("session_id").is_none());
        assert!(terminal.get("polling").is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn quiet_terminal_cache_expiry_releases_capture_without_inventing_an_outcome() {
        let _environment = environment();
        let directory = tempfile::tempdir().unwrap();
        let owner = format!("quiet-cache-{}", uuid::Uuid::new_v4());
        let release = directory.path().join("release");
        let _cleanup = InitialProcessCleanup {
            owner: &owner,
            release: release.clone(),
        };
        workspace_state::publish_resolved_workspace(&owner, directory.path().to_path_buf());
        let first = start(
            "while [ ! -f release ]; do sleep 0.01; done; printf tail; exit 7".into(),
            &owner,
            false,
        )
        .await;
        let id = first["session_id"].as_str().unwrap();
        let shell = bash_runtime::get_shell(id).unwrap();
        let capture = Arc::downgrade(shell.polled.as_ref().unwrap());
        tokio::time::advance(Duration::from_secs(3600)).await;
        assert!(
            bash_runtime::get_shell(id).is_some(),
            "running handles do not use the terminal-cache TTL"
        );
        assert!(WriteStdinTool::new()
            .invoke(json!({"session_id":id}), context("different-owner"))
            .await
            .is_err());
        tokio::time::resume();
        std::fs::write(release, b"release").unwrap();
        shell.polled.as_ref().unwrap().wait(5_000).await;
        assert!(shell.polled.as_ref().unwrap().is_complete().await);
        assert!(
            bash_runtime::get_shell(id).is_some(),
            "terminal result is initially readable"
        );
        tokio::time::pause();
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(
            bash_runtime::COMPLETED_SESSION_TTL_SECS + 1,
        ))
        .await;
        tokio::task::yield_now().await;
        assert!(bash_runtime::get_shell(id).is_none());
        let expired = WriteStdinTool::new()
            .invoke(json!({"session_id":id}), context(&owner))
            .await;
        assert!(
            matches!(expired, Err(ToolError::Execution(ref text)) if text.contains("expire") && text.contains("Host restart"))
        );
        drop(shell);
        assert!(
            capture.upgrade().is_none(),
            "expired capture releases its retained-session permit"
        );
    }

    #[tokio::test]
    async fn yielded_command_poll_returns_only_new_output_and_final_exit() {
        let _environment = environment();
        let gate = tempfile::tempdir().unwrap();
        let release = gate.path().join("release");
        let cmd = format!(
            "printf first; while [ ! -f '{}' ]; do sleep 0.01; done; printf second",
            release.display()
        );
        let first = start(cmd, "incremental-exec", false).await;
        assert_eq!(first["status"], "running");
        let id = first["session_id"].as_str().unwrap();
        std::fs::write(release, b"release").unwrap();
        let last = poll(id, "incremental-exec").await;
        assert_eq!(last["status"], "completed");
        assert_eq!(last["exit_code"], 0);
        assert!(last.get("session_id").is_none());
        assert_eq!(
            format!(
                "{}{}",
                first["output"].as_str().unwrap(),
                last["output"].as_str().unwrap()
            ),
            "firstsecond"
        );
        assert!(bash_runtime::get_shell(id).is_none());
    }

    #[tokio::test]
    async fn nonzero_exit_is_a_completed_command_outcome() {
        let _environment = environment();
        let result = start("printf problem >&2; exit 7".into(), "nonzero-exec", false).await;
        assert_eq!(result["status"], "completed");
        assert_eq!(result["exit_code"], 7);
        assert_eq!(result["output"], "problem");
    }

    #[tokio::test]
    async fn only_owner_can_read_or_write_handle() {
        let _environment = environment();
        let first = start("cat".into(), "owner-exec", true).await;
        let id = first["session_id"].as_str().unwrap();
        let denied = WriteStdinTool::new()
            .invoke(
                json!({"session_id":id,"chars":"stolen\n","eof":true}),
                context("other-exec"),
            )
            .await;
        assert!(matches!(denied, Err(ToolError::Execution(_))));
        let last = payload(
            WriteStdinTool::new()
                .invoke(
                    json!({"session_id":id,"chars":"owned\n","eof":true}),
                    context("owner-exec"),
                )
                .await
                .unwrap(),
        );
        assert_eq!(last["output"], "owned\n");
        assert_eq!(last["exit_code"], 0);
    }

    #[tokio::test]
    async fn retired_tool_names_cannot_route_to_a_live_exec_handle() {
        use bamboo_agent_core::{FunctionCall, ToolCall, ToolExecutionContext, ToolExecutor};

        let _environment = environment();
        let first = start("cat".into(), "legacy-boundary-exec", true).await;
        let id = first["session_id"].as_str().unwrap();
        let executor = crate::BuiltinToolExecutor::new();
        for (name, args) in [
            ("bash", json!({"command":"exit 0"})),
            ("Bash", json!({"command":"exit 0"})),
            ("execute_command", json!({"command":"exit 0"})),
            ("BashOutput", json!({"bash_id":id})),
            ("BashInput", json!({"bash_id":id,"input":"injected"})),
            ("KillShell", json!({"shell_id":id})),
        ] {
            let call = ToolCall {
                id: format!("retired-{name}"),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: name.to_string(),
                    arguments: args.to_string(),
                },
            };
            let result = executor
                .execute_with_context(
                    &call,
                    ToolExecutionContext {
                        session_id: Some("legacy-boundary-exec"),
                        ..ToolExecutionContext::none(&call.id)
                    },
                )
                .await;
            assert!(
                matches!(result, Err(ToolError::NotFound(_))),
                "{name}: {result:?}"
            );
        }
        let last = payload(
            WriteStdinTool::new()
                .invoke(
                    json!({"session_id":id,"chars":"owned","eof":true}),
                    context("legacy-boundary-exec"),
                )
                .await
                .unwrap(),
        );
        assert_eq!(last["output"], "owned");
        assert_eq!(last["exit_code"], 0);
    }

    #[tokio::test]
    async fn input_after_process_exit_returns_final_output_and_exit_code() {
        let _environment = environment();
        let directory = tempfile::tempdir().unwrap();
        let release = directory.path().join("release");
        let first = start(
            format!(
                "while [ ! -f '{}' ]; do sleep 0.01; done; printf final; exit 7",
                release.display()
            ),
            "exited-input-exec",
            true,
        )
        .await;
        let id = first["session_id"].as_str().unwrap();
        let shell = bash_runtime::get_shell(id).unwrap();
        std::fs::write(release, b"release").unwrap();
        timeout(Duration::from_secs(2), async {
            while !shell.polled.as_ref().unwrap().is_complete().await {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // Exercise the completed-process/no-stdin branch deterministically.
        shell.close_stdin().await;
        let last = payload(
            WriteStdinTool::new()
                .invoke(
                    json!({"session_id": id, "chars": "late input"}),
                    context("exited-input-exec"),
                )
                .await
                .unwrap(),
        );
        assert_eq!(last["status"], "completed");
        assert_eq!(last["exit_code"], 7);
        assert_eq!(last["output"], "final");
        assert!(last.get("session_id").is_none());
    }

    #[tokio::test]
    async fn broken_stdin_during_descendant_pipe_drain_keeps_short_yield_and_final_outcome() {
        let _environment = environment();
        let directory = tempfile::tempdir().unwrap();
        let release = directory.path().join("release");
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::write(&self.0, b"release");
            }
        }
        let _cleanup = Cleanup(release.clone());
        let first = start(
            format!(
                "sleep 30 </dev/null & \
                 while [ ! -f '{}' ]; do sleep 0.01; done; printf final; exit 7",
                release.display()
            ),
            "broken-stdin-drain-exec",
            true,
        )
        .await;
        let id = first["session_id"].as_str().unwrap();
        let shell = bash_runtime::get_shell(id).unwrap();
        let state = shell.polled.as_ref().unwrap();
        std::fs::write(release, b"release").unwrap();
        timeout(Duration::from_secs(1), async {
            while !state.process_exited() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!state.is_complete().await);
        // The real parent has exited and the descendant has no stdin reader;
        // its inherited output pipes keep completion unpublished for two seconds.
        let error = shell.write_stdin("probe", false).await.unwrap_err();
        assert!(error.contains("Failed to write to stdin"), "{error}");
        let yielded = payload(
            timeout(
                Duration::from_secs(1),
                WriteStdinTool::new().invoke(
                    json!({"session_id":id,"chars":"late input","yield_time_ms":250}),
                    context("broken-stdin-drain-exec"),
                ),
            )
            .await
            .unwrap()
            .unwrap(),
        );
        assert_eq!(yielded["status"], "running");
        assert_eq!(yielded["session_id"], id);
        let last = timeout(Duration::from_secs(5), poll(id, "broken-stdin-drain-exec"))
            .await
            .unwrap();
        assert_eq!(last["status"], "error");
        assert_eq!(last["exit_code"], 7);
        assert!(last["error"]
            .as_str()
            .unwrap()
            .contains("captured output is incomplete"));
        assert!(last.get("session_id").is_none());
        assert_eq!(
            format!(
                "{}{}{}",
                first["output"].as_str().unwrap(),
                yielded["output"].as_str().unwrap(),
                last["output"].as_str().unwrap()
            ),
            "final"
        );
    }

    #[tokio::test]
    async fn live_stdin_errors_stay_errors_and_do_not_consume_unread_output() {
        let _environment = environment();
        let directory = tempfile::tempdir().unwrap();
        let release = directory.path().join("release");
        let finish = directory.path().join("finish");
        struct Release(PathBuf, PathBuf);
        impl Drop for Release {
            fn drop(&mut self) {
                let _ = std::fs::write(&self.0, b"release");
                let _ = std::fs::write(&self.1, b"finish");
            }
        }
        let _release = Release(release.clone(), finish.clone());
        let first = start(
            format!(
                "while [ ! -f '{}' ]; do sleep 0.01; done; printf unread; \
                 while [ ! -f '{}' ]; do sleep 0.01; done; printf done",
                release.display(),
                finish.display()
            ),
            "live-stdin-error-exec",
            false,
        )
        .await;
        let id = first["session_id"].as_str().unwrap();
        let shell = bash_runtime::get_shell(id).unwrap();
        let state = shell.polled.as_ref().unwrap();
        std::fs::write(release, b"release").unwrap();
        timeout(Duration::from_secs(1), async {
            while state.output.lock().await.bytes != b"unread" {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let error = timeout(
            Duration::from_secs(1),
            WriteStdinTool::new().invoke(
                json!({"session_id":id,"chars":"not accepted","yield_time_ms":250}),
                context("live-stdin-error-exec"),
            ),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(
            matches!(error, ToolError::Execution(message) if message == format!(
                "Shell '{id}' has no interactive stdin pipe. Use exec_command with interactive=true for commands that need input."
            ))
        );
        assert!(!state.process_exited());
        assert!(!state.is_complete().await);
        assert_eq!(state.output.lock().await.bytes, b"unread");
        std::fs::write(finish, b"finish").unwrap();
        let last = poll(id, "live-stdin-error-exec").await;
        assert_eq!(last["status"], "completed");
        assert_eq!(last["exit_code"], 0);
        assert_eq!(last["output"], "unreaddone");
    }

    #[tokio::test]
    async fn interactive_bytes_and_eof_finish_without_implicit_newline() {
        let _environment = environment();
        let first = start("cat".into(), "interactive-exec", true).await;
        let id = first["session_id"].as_str().unwrap();
        let last = payload(
            WriteStdinTool::new()
                .invoke(
                    json!({"session_id":id,"chars":"answer","eof":true}),
                    context("interactive-exec"),
                )
                .await
                .unwrap(),
        );
        assert_eq!(last["status"], "completed");
        assert_eq!(last["output"], "answer");
        assert_eq!(last["exit_code"], 0);
    }

    #[tokio::test]
    async fn ctrl_c_stops_existing_command_and_returns_drained_result() {
        let _environment = environment();
        let first = start("exec sleep 30".into(), "interrupt-exec", false).await;
        let id = first["session_id"].as_str().unwrap();
        let last = payload(
            WriteStdinTool::new()
                .invoke(
                    json!({"session_id":id,"chars":"\u{3}","yield_time_ms":2000}),
                    context("interrupt-exec"),
                )
                .await
                .unwrap(),
        );
        assert_eq!(last["status"], "killed");
        assert!(last.get("session_id").is_none());
    }

    #[tokio::test]
    async fn inherited_descendant_pipes_have_bounded_drain_and_explicit_incomplete_result() {
        let _environment = environment();
        let cmd = "sleep 30 & printf done".to_owned();
        let first = start(cmd, "inherited-pipes-exec", false).await;
        let id = first["session_id"].as_str().unwrap();
        let last = timeout(Duration::from_secs(5), poll(id, "inherited-pipes-exec"))
            .await
            .unwrap();
        assert_eq!(last["status"], "error");
        assert!(last.get("session_id").is_none());
        assert!(last["error"]
            .as_str()
            .unwrap()
            .contains("captured output is incomplete"));
        assert_eq!(
            format!(
                "{}{}",
                first["output"].as_str().unwrap(),
                last["output"].as_str().unwrap()
            ),
            "done"
        );
    }

    #[derive(Default)]
    struct CompletionCounter(AtomicUsize);
    impl BashCompletionSink for CompletionCounter {
        fn on_bash_completed(&self, _info: BashCompletionInfo) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn polled_handles_preserve_owner_without_legacy_wait_or_completion_push() {
        let _environment = environment();
        let sink = Arc::new(CompletionCounter::default());
        let mut ctx = context("pull-exec");
        ctx.can_async_resume = true;
        ctx.bash_completion_sink = Some(sink.clone());
        let (event_tx, mut event_rx) = tokio::sync::mpsc::channel(8);
        ctx.event_tx = Some(event_tx);
        let first = payload(
            ExecCommandTool::new()
                .invoke(
                    json!({"cmd":"cat","interactive":true,"yield_time_ms":250}),
                    ctx,
                )
                .await
                .unwrap(),
        );
        let id = first["session_id"].as_str().unwrap();
        let shell = bash_runtime::get_shell(id).unwrap();
        assert_eq!(shell.session_id.as_deref(), Some("pull-exec"));
        assert!(bash_runtime::running_shells_for_session("pull-exec").is_empty());
        payload(
            WriteStdinTool::new()
                .invoke(json!({"session_id":id,"eof":true}), context("pull-exec"))
                .await
                .unwrap(),
        );
        assert_eq!(sink.0.load(Ordering::SeqCst), 0);
        assert!(timeout(Duration::from_secs(2), event_rx.recv())
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn local_task_drain_retains_final_output_until_the_model_polls() {
        let _environment = environment();
        let resources =
            crate::LocalTaskResources::new("local-exec", "local-run", chrono::Utc::now());
        let first = resources
            .scope(start(
                "printf before; exec sleep 30".into(),
                "local-exec",
                false,
            ))
            .await;
        let id = first["session_id"].as_str().unwrap();
        timeout(Duration::from_secs(5), resources.close_and_drain())
            .await
            .unwrap()
            .unwrap();
        assert!(
            bash_runtime::get_shell(id).is_some(),
            "finished output must survive resource finalization"
        );
        let last = poll(id, "local-exec").await;
        assert!(last.get("session_id").is_none());
        assert_eq!(last["status"], "killed");
        assert_eq!(
            format!(
                "{}{}",
                first["output"].as_str().unwrap(),
                last["output"].as_str().unwrap()
            ),
            "before"
        );
    }
    // Re-execute this synchronous test in a real OS child. Its retained
    // std::process::Child is the sleeper's sole reap/kill authority; unlike a
    // shell job table, it cannot asynchronously reap and recycle that PID.
    const FORK_HELPER_TEST: &str =
        "tools::exec_command::tests::process_tests::initial_exec_fork_fixture_process";

    #[test]
    fn initial_exec_fork_fixture_process() {
        let Ok(directory) = std::env::var("BAMBOO_INITIAL_EXEC_FIXTURE_DIR") else {
            return;
        };
        let directory = PathBuf::from(directory);
        let name = std::env::var("BAMBOO_INITIAL_EXEC_FIXTURE_NAME").unwrap();
        assert!(["target", "survivor", "unrelated"].contains(&name.as_str()));
        if !directory.exists() {
            return;
        }
        struct Sleeper(Option<std::process::Child>);
        impl Sleeper {
            fn stop(&mut self) -> std::io::Result<()> {
                let Some(mut child) = self.0.take() else {
                    return Ok(());
                };
                // Child retains the unreaped identity even if sleep exited.
                // Consume it once: an uncertain wait never permits a PID retry.
                let killed = child.kill();
                let waited = child.wait();
                killed?;
                waited.map(|_| ())
            }
        }
        impl Drop for Sleeper {
            fn drop(&mut self) {
                if let Err(error) = self.stop() {
                    eprintln!("fork helper cleanup unconfirmed: {error}");
                }
            }
        }
        let child = std::process::Command::new("/bin/sleep")
            .arg("30")
            .spawn()
            .unwrap();
        let mut sleeper = Sleeper(Some(child));
        std::fs::write(
            directory.join(format!("{name}.sleep")),
            sleeper.0.as_ref().unwrap().id().to_string(),
        )
        .unwrap();
        std::fs::write(
            directory.join(format!("{name}.helper")),
            std::process::id().to_string(),
        )
        .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while directory.exists()
            && !directory.join(format!("{name}.release")).exists()
            && std::time::Instant::now() < deadline
        {
            if directory.join(format!("{name}.probe")).exists() {
                let _ = std::fs::write(directory.join(format!("{name}.alive")), b"alive");
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        sleeper
            .stop()
            .expect("fork helper must kill and reap its owned sleeper");
        let _ = std::fs::write(directory.join(format!("{name}.cleaned")), b"cleaned");
    }

    fn shell_quote(value: &str) -> String {
        format!("'{}'", value.replace('\'', "'\"'\"'"))
    }

    struct ForkFixture {
        directory: tempfile::TempDir,
    }

    impl ForkFixture {
        fn new() -> Self {
            Self {
                directory: tempfile::tempdir().unwrap(),
            }
        }

        fn path(&self, name: &str) -> PathBuf {
            self.directory.path().join(name)
        }

        fn helper_command(&self, name: &str) -> String {
            format!("BAMBOO_INITIAL_EXEC_FIXTURE_DIR={} BAMBOO_INITIAL_EXEC_FIXTURE_NAME={} {} --exact {} --test-threads=1 --nocapture",
                shell_quote(self.directory.path().to_str().unwrap()), shell_quote(name),
                shell_quote(std::env::current_exe().unwrap().to_str().unwrap()), shell_quote(FORK_HELPER_TEST))
        }

        fn command(&self, early_exit: bool) -> String {
            format!(
                "printf '%s' \"$$\" > target.leader; {} & {}",
                self.helper_command("target"),
                if early_exit { "exit 7" } else { "wait" }
            )
        }

        fn release(&self) {
            for name in ["target", "survivor", "unrelated"] {
                let _ = std::fs::write(self.path(&format!("{name}.release")), b"release");
            }
        }

        fn ready(&self, name: &str) -> bool {
            ["sleep", "helper"].into_iter().all(|suffix| {
                std::fs::read_to_string(self.path(&format!("{name}.{suffix}")))
                    .ok()
                    .and_then(|text| text.parse::<u32>().ok())
                    .is_some_and(|pid| pid > 0)
            })
        }

        fn pid(&self, name: &str) -> u32 {
            std::fs::read_to_string(self.path(name))
                .unwrap()
                .parse()
                .unwrap()
        }
    }

    impl Drop for ForkFixture {
        fn drop(&mut self) {
            self.release();
        }
    }

    struct UnrelatedFork {
        child: std::process::Child,
        release: PathBuf,
    }

    impl Drop for UnrelatedFork {
        fn drop(&mut self) {
            let _ = std::fs::write(&self.release, b"release");
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            loop {
                match self.child.try_wait() {
                    Ok(Some(_)) => return,
                    Ok(None) => {}
                    Err(error) => {
                        eprintln!(
                            "unrelated fixture cleanup could not confirm child ownership: {error}"
                        );
                        return;
                    }
                }
                if std::time::Instant::now() >= deadline {
                    break;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            // The actual Child remains unreaped and was created in this
            // fixture's private group. Never signal any marker-file PID.
            if unsafe { libc::kill(-(self.child.id() as libc::pid_t), libc::SIGKILL) } != 0 {
                eprintln!(
                    "unrelated fixture group cleanup request failed: {}",
                    std::io::Error::last_os_error()
                );
            }
            if let Err(error) = self.child.wait() {
                eprintln!("unrelated fixture reap unconfirmed: {error}");
            }
        }
    }

    fn fork_process_running(pid: u32) -> bool {
        // Read-only observation works on Darwin and Linux and rejects zombies.
        let output = std::process::Command::new("ps")
            .args(["-o", "stat=", "-p", &pid.to_string()])
            .output()
            .unwrap();
        let state = String::from_utf8_lossy(&output.stdout);
        !state.trim().is_empty() && !state.trim_start().starts_with(['Z', 'X'])
    }

    async fn fork_ready(fixture: &ForkFixture, name: &str) {
        timeout(Duration::from_secs(2), async {
            while !fixture.ready(name) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("real forked descendant did not start");
    }

    async fn cancelled_initial_fork(
        early_exit: bool,
        before_first_poll: bool,
        after_prepared: bool,
    ) {
        let _environment = environment();
        assert!(crate::LocalTaskResources::current().is_none());
        let fixture = ForkFixture::new();
        let owner = format!("initial-fork-{}", uuid::Uuid::new_v4());
        let _cleanup = InitialProcessCleanup {
            owner: &owner,
            release: fixture.path("target.release"),
        };
        workspace_state::publish_resolved_workspace(&owner, fixture.directory.path().to_path_buf());
        let survivor = start(
            format!("{} & wait", fixture.helper_command("survivor")),
            &owner,
            false,
        )
        .await;
        let survivor_id = survivor["session_id"].as_str().unwrap();
        fork_ready(&fixture, "survivor").await;
        use std::os::unix::process::CommandExt;
        let mut unrelated = UnrelatedFork {
            child: std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    FORK_HELPER_TEST,
                    "--test-threads=1",
                    "--nocapture",
                ])
                .env("BAMBOO_INITIAL_EXEC_FIXTURE_DIR", fixture.directory.path())
                .env("BAMBOO_INITIAL_EXEC_FIXTURE_NAME", "unrelated")
                .process_group(0)
                .spawn()
                .unwrap(),
            release: fixture.path("unrelated.release"),
        };
        fork_ready(&fixture, "unrelated").await;

        let tool = ExecCommandTool::new();
        let mut invocation =
            tool.invoke(json!({"cmd":fixture.command(early_exit)}), context(&owner));
        assert!(futures::poll!(invocation.as_mut()).is_pending());
        if before_first_poll {
            // Do not yield this current-thread runtime. OS children can fork,
            // but neither product supervisor nor completion task can poll yet.
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while !fixture.ready("target") && std::time::Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(1));
            }
            assert!(fixture.ready("target"));
        } else {
            fork_ready(&fixture, "target").await;
        }
        let ids = bash_runtime::uncollected_polled_shells_for_session(&owner);
        let id = ids.iter().find(|id| id.as_str() != survivor_id).unwrap();
        let shell = bash_runtime::get_shell(id).unwrap();
        let state = shell.polled.as_ref().unwrap();
        let target_sleep = fixture.pid("target.sleep");
        let target_helper = fixture.pid("target.helper");
        let survivor_sleep = fixture.pid("survivor.sleep");
        let unrelated_sleep = fixture.pid("unrelated.sleep");
        if early_exit {
            timeout(Duration::from_secs(2), async {
                while fork_process_running(fixture.pid("target.leader")) {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("leader did not exit naturally");
        }
        if after_prepared {
            // Leave invoke unpolled after its first suspension. Its real
            // completion task reaches the existing two-second pipe timeout,
            // but this caller still has not committed initial delivery.
            timeout(Duration::from_secs(3), async {
                while state.output.lock().await.error.is_none() {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("bounded incomplete result was not prepared");
        }
        let descendant_started = fork_process_running(target_sleep);
        drop(invocation);
        state.wait(2000).await;
        let cancelled_sleep_stopped = !fork_process_running(target_sleep);
        let cancelled_helper_stopped = !fork_process_running(target_helper);
        let registry_removed = bash_runtime::get_shell(id).is_none();
        let actually_reaped = state.process_exited();

        // Cancelling a later poll must not acquire initial cancellation power.
        let poll_tool = WriteStdinTool::new();
        let mut later = poll_tool.invoke(json!({"session_id":survivor_id}), context(&owner));
        assert!(futures::poll!(later.as_mut()).is_pending());
        drop(later);
        std::fs::write(fixture.path("survivor.probe"), b"probe").unwrap();
        std::fs::write(fixture.path("unrelated.probe"), b"probe").unwrap();
        let controls_answered = timeout(Duration::from_secs(2), async {
            while !fixture.path("survivor.alive").exists()
                || !fixture.path("unrelated.alive").exists()
            {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .is_ok();
        let controls_running =
            fork_process_running(survivor_sleep) && fork_process_running(unrelated_sleep);

        // Always complete RED/control cleanup before asserting the captured
        // product failure. Each Rust helper owns and waits its own sleeper.
        fixture.release();
        let cleanup_stopped = timeout(Duration::from_secs(3), async {
            while [target_sleep, target_helper, survivor_sleep, unrelated_sleep]
                .into_iter()
                .any(fork_process_running)
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .is_ok();
        state.wait(2000).await;
        let cleanup_capture_complete = state.is_complete().await;
        let survivor_result = poll(survivor_id, &owner).await;
        let unrelated_status = timeout(Duration::from_secs(2), async {
            loop {
                if let Some(status) = unrelated.child.try_wait().unwrap() {
                    break status;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("unrelated control was not reaped");
        bash_runtime::remove_shell(id);
        assert!(
            cleanup_stopped && cleanup_capture_complete,
            "fork fixture cleanup did not finish"
        );
        assert_eq!(survivor_result["status"], "completed");
        assert!(survivor_result.get("session_id").is_none());
        assert!(unrelated_status.success());
        eprintln!("INITIAL_EXEC_FORK_CLEANUP_CONFIRMED early_exit={early_exit} before_first_poll={before_first_poll} after_prepared={after_prepared} all_sleepers_stopped=true survivor_reaped=true unrelated_reaped=true capture_complete=true");
        assert!(
            descendant_started,
            "fixture did not exercise a live long-lived descendant"
        );
        assert!(
            controls_answered && controls_running,
            "initial cancellation stopped a delivered or unrelated sibling"
        );
        assert!(
            registry_removed && actually_reaped,
            "initial cancellation did not remove/reap its leader"
        );
        assert!(
            cancelled_sleep_stopped && cancelled_helper_stopped,
            "cancelled initial exec left a forked descendant alive"
        );
    }

    #[tokio::test]
    async fn cancelled_initial_exec_stops_long_lived_fork_without_stopping_siblings() {
        cancelled_initial_fork(false, false, false).await;
    }

    #[tokio::test]
    async fn cancelled_initial_exec_fork_before_supervisor_first_poll() {
        cancelled_initial_fork(false, true, false).await;
    }

    #[tokio::test]
    async fn cancelled_initial_exec_fork_after_natural_leader_exit() {
        cancelled_initial_fork(true, false, false).await;
    }

    #[tokio::test]
    async fn cancelled_initial_exec_fork_after_incomplete_result_preparation() {
        cancelled_initial_fork(true, false, true).await;
    }
}
