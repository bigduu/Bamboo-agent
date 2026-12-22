//! Hold one Child at its provider and prove that the Parent can use both
//! sibling results and reuse an idle Child before the last lane returns.
use super::*;

async fn next_turn(
    requests: &mut mpsc::UnboundedReceiver<native_work::ModelRequest>,
) -> native_work::ModelRequest {
    tokio::time::timeout(WAIT, async {
        loop {
            let request = requests.recv().await.unwrap();
            // An in-progress Task starts a separate evaluator on the same
            // provider. Leave the plan unchanged whichever request arrives first.
            if matches!(request.tools.as_slice(), [tool] if tool.function.name == "update_task_item") {
                let _ = request.reply.send(LLMChunk::Token("Still in progress.".into()));
                continue;
            }
            return request;
        }
    })
    .await
    .expect("Parent or Child model turn")
}

async fn parent_and_child_turns(
    requests: &mut mpsc::UnboundedReceiver<native_work::ModelRequest>,
    call_id: &str,
) -> (native_work::ModelRequest, native_work::ModelRequest) {
    let a = next_turn(requests).await;
    let b = next_turn(requests).await;
    if a.messages
        .iter()
        .any(|m| m.tool_call_id.as_deref() == Some(call_id))
    {
        (a, b)
    } else {
        (b, a)
    }
}

async fn wait_for_suspension(state: &AppState, id: &str) {
    tokio::time::timeout(WAIT, async {
        loop {
            let saved = state.storage.load_session(id).await.unwrap().unwrap();
            if saved
                .agent_runtime_state
                .as_ref()
                .is_some_and(|s| s.waiting_for_children.is_some())
                && !state
                    .session_activation_router
                    .has_activation_owner_or_reservation(id)
                    .await
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("Parent suspended with its durable wait");
}

async fn wait_for_idle_child(state: &AppState, id: &str) {
    tokio::time::timeout(WAIT, async {
        while state
            .session_activation_router
            .has_activation_owner_or_reservation(id)
            .await
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("Child released its activation");
}

#[actix_web::test]
async fn parent_uses_two_child_results_while_third_is_still_running() {
    exercise_parent(false).await;
}

#[actix_web::test]
async fn parent_uses_two_child_results_with_queued_input_and_two_waits_in_one_batch() {
    exercise_parent(true).await;
}

struct PartialRun {
    state: web::Data<AppState>,
    root: Session,
    requests: mpsc::UnboundedReceiver<native_work::ModelRequest>,
    one: String,
    two: String,
    three: String,
    last: native_work::ModelRequest,
    resumed: native_work::ModelRequest,
}

async fn partial_run(home: &Path) -> PartialRun {
    let (state, root, mut requests, mut parent) = open_parent(home).await;
    let facts = capabilities(&parent);
    assert_eq!(facts["role"], "root");
    assert_eq!(facts["permission"], "auto");
    assert_eq!(facts["depth"], 0);
    assert_eq!(facts["SubAgent.create"], "callable");
    assert!(!parent
        .tools
        .iter()
        .any(|s| s.function.name == "session_control"));
    let mut children = Vec::new();
    for lane in ["one", "two", "three"] {
        let launch = format!("launch-{lane}");
        model_tool(
            parent,
            &launch,
            "SubAgent",
            json!({"message":format!("Review lane {lane}.")}),
        );
        let (receipt, child) = parent_and_child_turns(&mut requests, &launch).await;
        let child_facts = capabilities(&child);
        assert_eq!(child_facts["role"], "child");
        assert_eq!(child_facts["scope"], "parent_assignment");
        assert_eq!(child_facts["depth"], 1);
        assert_eq!(child_facts["max_depth"], facts["max_depth"]);
        let response = model_tool_result(&receipt, &launch);
        let id = response["actor_id"].as_str().unwrap().to_owned();
        children.push((id, child));
        parent = receipt;
    }
    model_tool(parent, "wait-three", "SubAgent", json!({"intent":"wait"}));
    wait_for_suspension(&state, &root.id).await;
    let [(one, first), (two, second), (three, last)] = children.try_into().ok().unwrap();
    first
        .reply
        .send(LLMChunk::Token("first-ready-732".into()))
        .unwrap();
    let resumed = next_turn(&mut requests).await;
    assert!(resumed
        .messages
        .iter()
        .any(|m| m.content.contains("first-ready-732")));
    let before = state.session_inbox.inspect(&root.id).await.unwrap();
    second
        .reply
        .send(LLMChunk::Token("second-ready-384".into()))
        .unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            let backlog = state.session_inbox.inspect(&root.id).await.unwrap();
            if backlog.generation > before.generation
                && backlog.interrupt_generation == backlog.generation
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    PartialRun {
        state,
        root,
        requests,
        one,
        two,
        three,
        last,
        resumed,
    }
}

fn independent_plan() -> Value {
    json!({"tasks":[
        {"id":"one","content":"Check the first result","status":"completed"},
        {"id":"slow","content":"Collect the third result","status":"in_progress"},
        {"id":"apply","content":"Verify the first finding","status":"pending","depends_on":["one"]},
        {"id":"combine","content":"Compare all results","status":"pending","depends_on":["slow"]}
    ]})
}

async fn exercise_parent(queued_and_batched: bool) {
    let home = tempfile::tempdir().unwrap();
    let PartialRun {
        state,
        root,
        mut requests,
        one,
        two,
        three,
        last,
        resumed,
    } = partial_run(home.path()).await;
    model_tool(resumed, "apply-first", "Task", independent_plan());
    let second_turn = next_turn(&mut requests).await;
    let new_result = second_turn
        .messages
        .iter()
        .find(|m| m.content.contains("second-ready-384"))
        .expect("the active Parent should see the second partial result at the next tool boundary");
    assert!(new_result.content.contains(&three));
    assert!(!new_result.content.contains(&one));
    assert_eq!(
        state
            .storage
            .load_session(&three)
            .await
            .unwrap()
            .unwrap()
            .last_run_status()
            .as_deref(),
        Some("running")
    );
    let saved = state.storage.load_session(&root.id).await.unwrap().unwrap();
    let plan = saved.task_list.unwrap();
    assert_eq!(plan.session_id, root.id);
    assert_eq!(plan.items.len(), 4);
    let armed = saved
        .agent_runtime_state
        .unwrap()
        .waiting_for_children
        .unwrap();
    assert!(armed.child_session_ids.contains(&three));
    wait_for_idle_child(&state, &one).await;
    wait_for_idle_child(&state, &two).await;
    // An exact contribution outranks work on a prerequisite, unless the
    // author has a queued assignment. A claim alone carries no weight.
    use bamboo_storage::v2::team_board::{Action, Kind};
    let (direct, prior) = if queued_and_batched {
        (&two, &one)
    } else {
        (&one, &two)
    };
    for (id, key, kind) in [
        (prior, "apply/claim", Kind::Claim),
        (prior, "one", Kind::Contract),
        (direct, "apply/tests", Kind::Evidence),
    ] {
        let child = state.storage.load_session(id).await.unwrap().unwrap();
        state
            .session_store
            .team_board(
                &(&child).into(),
                Action::Post {
                    key: key.into(),
                    kind,
                    text: "private-team-text".into(),
                },
            )
            .await
            .unwrap();
    }
    if queued_and_batched {
        // Stage an assignment without activating it. The previous run still
        // says completed, but its Child is already spoken for.
        state
            .session_inbox
            .deliver(&bamboo_domain::SessionMessageEnvelope::user_input(
                &two,
                "A different assignment is waiting.",
            ))
            .await
            .unwrap();
        assert_eq!(state.session_inbox.inspect(&two).await.unwrap().pending, 1);
    }
    model_tool(
        second_turn,
        "wait-broad",
        "SubAgent",
        json!({"intent":"wait"}),
    );
    let offered = next_turn(&mut requests).await;
    let work = model_tool_result(&offered, "wait-broad");
    assert_eq!(work["status"], "work_available", "{work}");
    assert_eq!(work["ready_task_ids"], json!(["apply"]));
    assert_eq!(work["blocked_task_ids"], json!(["combine"]));
    assert_eq!(work["assignments"][0]["task_id"], "apply");
    assert_eq!(work["assignments"][0]["target"], one, "{work}");
    assert_eq!(work["reusable_targets"][0], one, "{work}");
    assert!(!work.to_string().contains("private-team-text"));
    assert!(work["reusable_targets"]
        .as_array()
        .unwrap()
        .contains(&work["assignments"][0]["target"]));
    assert_eq!(work["active_count"], 1);
    let completed = work["completed_targets"].as_array().unwrap();
    assert_eq!(completed.len(), 2);
    assert!(completed.contains(&json!(one)) && completed.contains(&json!(two)));
    assert_eq!(work["waiting_on"], 0);
    assert!(work.get("runtime_control").is_none());
    let targets = work["reusable_targets"].as_array().unwrap();
    assert_eq!(
        targets.len(),
        if queued_and_batched { 1 } else { 2 },
        "{work}"
    );
    assert_eq!(targets.contains(&json!(two)), !queued_and_batched);
    let matches = work["worker_matches"].as_array().unwrap();
    assert_eq!(matches.len(), 2);
    let selected = matches.iter().find(|row| row["target"] == one).unwrap();
    assert_eq!(selected["match"]["route"], "continue_assignment");
    assert_eq!(
        selected["match"]["contribution"],
        if queued_and_batched {
            "dependency"
        } else {
            "task"
        },
        "{work}"
    );
    let target = targets.iter().find(|id| *id == &one).unwrap();
    let saved = state.storage.load_session(&root.id).await.unwrap().unwrap();
    assert_eq!(
        saved.task_list.unwrap().items[2].status,
        bamboo_domain::TaskItemStatus::Pending
    );
    assert_eq!(
        saved
            .agent_runtime_state
            .unwrap()
            .waiting_for_children
            .as_ref(),
        Some(&armed)
    );

    // The Parent selects the assignment. The Host must actually deliver it to
    // the same Child with its history and no fourth child or extra capacity.
    model_tool(
        offered,
        "reuse-one",
        "SubAgent",
        json!({
            "target":target, "message":"Verify the first finding against its source (verify-937)."
        }),
    );
    let (receipt, followup) = parent_and_child_turns(&mut requests, "reuse-one").await;
    let delivery = model_tool_result(&receipt, "reuse-one");
    assert_eq!(delivery["actor_id"], one);
    assert!(delivery["delivery_message_id"].is_string(), "{delivery}");
    for token in ["first-ready-732", "verify-937"] {
        assert!(followup.messages.iter().any(|m| m.content.contains(token)));
    }
    assert_eq!(
        state
            .storage
            .list_child_run_statuses(&root.id)
            .await
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        state
            .storage
            .load_session(&three)
            .await
            .unwrap()
            .unwrap()
            .last_run_status()
            .as_deref(),
        Some("running")
    );

    // No new result. The second completed Child is still available, but the
    // same Task cannot cause another turn until a fresh outcome arrives.
    model_tool(receipt, "wait-again", "SubAgent", json!({"intent":"wait"}));
    wait_for_suspension(&state, &root.id).await;
    followup
        .reply
        .send(LLMChunk::Token("verified-ready-486".into()))
        .unwrap();
    let verified = next_turn(&mut requests).await;
    assert!(verified
        .messages
        .iter()
        .any(|m| m.content.contains("verified-ready-486")));
    if queued_and_batched {
        wait_for_idle_child(&state, &one).await;
        let calls = ["offer-new", "wait-last"].map(|id| ToolCall {
            id: id.to_owned(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "SubAgent".into(),
                arguments: json!({"intent":"wait"}).to_string(),
            },
        });
        verified
            .reply
            .send(LLMChunk::ToolCalls(calls.into()))
            .unwrap();
    } else {
        model_tool(
            verified,
            "wait-last",
            "SubAgent",
            json!({"intent":"wait","target":three}),
        );
    }
    wait_for_suspension(&state, &root.id).await;
    last.reply
        .send(LLMChunk::Token("third-ready-165".into()))
        .unwrap();
    let done = next_turn(&mut requests).await;
    if queued_and_batched {
        let fresh = model_tool_result(&done, "offer-new");
        assert_eq!(fresh["status"], "work_available", "{fresh}");
        assert_eq!(fresh["completed_targets"], json!([one]));
        assert_eq!(fresh["reusable_targets"], json!([one]));
        assert_eq!(model_tool_result(&done, "wait-last")["status"], "waiting");
    }
    for token in [
        "first-ready-732",
        "second-ready-384",
        "verified-ready-486",
        "third-ready-165",
    ] {
        assert_eq!(
            done.messages
                .iter()
                .filter(|m| m.content.contains(token))
                .count(),
            1,
            "{token} should arrive once"
        );
    }
    done.reply
        .send(LLMChunk::Token("Reviewed all three.".into()))
        .unwrap();
    tokio::time::timeout(WAIT, async {
        while state
            .session_activation_router
            .has_activation_owner_or_reservation(&root.id)
            .await
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    for id in [&root.id, &one, &two, &three] {
        let session = state.storage.load_session(id).await.unwrap().unwrap();
        assert_eq!(session.last_run_status().as_deref(), Some("completed"));
        assert!(session
            .agent_runtime_state
            .unwrap()
            .waiting_for_children
            .is_none());
    }
    assert_eq!(
        state.session_inbox.inspect(&root.id).await.unwrap().pending,
        0
    );
    state.shutdown().await;
}

#[actix_web::test]
async fn parent_advances_locally_without_reusable_children() {
    exercise_local_progress(LocalPlan::Ready).await;
}

#[actix_web::test]
async fn parent_reviews_results_once_without_a_task_list() {
    exercise_local_progress(LocalPlan::Absent).await;
}

#[actix_web::test]
async fn parent_waits_when_every_remaining_task_depends_on_the_slow_child() {
    exercise_local_progress(LocalPlan::Blocked).await;
}

#[derive(Clone, Copy)]
enum LocalPlan {
    Ready,
    Absent,
    Blocked,
}

async fn exercise_local_progress(plan: LocalPlan) {
    let home = tempfile::tempdir().unwrap();
    let PartialRun {
        state,
        root,
        mut requests,
        one,
        two,
        three,
        last,
        resumed,
    } = partial_run(home.path()).await;
    // Commit a boundary so both sealed results are in the Parent's context.
    match plan {
        LocalPlan::Absent => model_tool(
            resumed,
            "inspect-first",
            "SubAgent",
            json!({"intent":"inspect", "target":one, "message":"overview"}),
        ),
        LocalPlan::Ready | LocalPlan::Blocked => {
            let mut tasks = independent_plan();
            if matches!(plan, LocalPlan::Blocked) {
                tasks["tasks"][2]["depends_on"] = json!(["slow"]);
            }
            model_tool(resumed, "record-plan", "Task", tasks);
        }
    }
    let before = next_turn(&mut requests).await;
    assert!(before
        .messages
        .iter()
        .any(|m| m.content.contains("second-ready-384")));
    for id in [&one, &two] {
        wait_for_idle_child(&state, id).await;
        state
            .session_inbox
            .deliver(&bamboo_domain::SessionMessageEnvelope::user_input(
                id,
                "Reserved for another assignment.",
            ))
            .await
            .unwrap();
    }
    let saved = state.storage.load_session(&root.id).await.unwrap().unwrap();
    let armed = saved
        .agent_runtime_state
        .unwrap()
        .waiting_for_children
        .unwrap();
    assert!(armed.child_session_ids.contains(&three));
    model_tool(before, "broad", "SubAgent", json!({"intent":"wait"}));
    if !matches!(plan, LocalPlan::Blocked) {
        let offered = next_turn(&mut requests).await;
        let work = model_tool_result(&offered, "broad");
        assert_eq!(work["active_count"], 1, "{work}");
        assert_eq!(work["reusable_targets"], json!([]));
        let completed = work["completed_targets"].as_array().unwrap();
        assert_eq!(completed.len(), 2);
        assert!(completed.contains(&json!(one)) && completed.contains(&json!(two)));
        let saved = state.storage.load_session(&root.id).await.unwrap().unwrap();
        assert_eq!(
            saved.agent_runtime_state.unwrap().waiting_for_children,
            Some(armed)
        );
        if matches!(plan, LocalPlan::Absent) {
            assert_eq!(work["status"], "results_available");
            assert!(work.get("ready_task_ids").is_none());
            assert!(saved.task_list.is_none());
        } else {
            assert_eq!(work["status"], "work_available");
            assert_eq!(work["ready_task_ids"], json!(["apply"]));
            assert_eq!(work["blocked_task_ids"], json!(["combine"]));
            assert_eq!(
                saved.task_list.unwrap().items[2].status,
                bamboo_domain::TaskItemStatus::Pending
            );
        }
        // This is real work by the Parent while the third provider is gated.
        let source = home.path().canonicalize().unwrap().join("evidence.txt");
        std::fs::write(&source, "local-proof-831").unwrap();
        model_tool(offered, "verify-now", "Read", json!({"file_path":source}));
        let verified = next_turn(&mut requests).await;
        let proof = verified
            .messages
            .iter()
            .find(|m| m.tool_call_id.as_deref() == Some("verify-now"))
            .unwrap();
        assert_eq!(proof.tool_success, Some(true), "{}", proof.content);
        assert!(
            proof.content.contains("local-proof-831"),
            "{}",
            proof.content
        );
        let verified = if matches!(plan, LocalPlan::Ready) {
            // A new dependency just cleared. No new Child result or capacity
            // change occurred, and the third provider is still gated.
            let mut updated = independent_plan();
            updated["tasks"][2]["status"] = json!("completed");
            updated["tasks"].as_array_mut().unwrap().push(json!({
                "id":"publish","content":"Publish the verified finding","status":"pending","depends_on":["apply"]
            }));
            model_tool(verified, "unlock", "Task", updated);
            let ready = next_turn(&mut requests).await;
            model_tool(ready, "reschedule", "SubAgent", json!({"intent":"wait"}));
            let followup = next_turn(&mut requests).await;
            let reply = model_tool_result(&followup, "reschedule");
            assert_eq!(reply["ready_task_ids"], json!(["publish"]), "{reply}");
            assert_eq!(reply["newly_ready"], true);
            assert_eq!(reply["completed_targets"], json!([]));
            assert_eq!(reply["worker_matches"].as_array().unwrap().len(), 2);
            assert_eq!(reply["reusable_targets"], json!([]));
            assert_eq!(reply["blocked_task_ids"], json!(["combine"]));
            followup
        } else {
            verified
        };
        model_tool(verified, "unchanged", "SubAgent", json!({"intent":"wait"}));
    }
    wait_for_suspension(&state, &root.id).await;
    let wait_id = if matches!(plan, LocalPlan::Blocked) {
        "broad"
    } else {
        "unchanged"
    };
    let suspended = state.storage.load_session(&root.id).await.unwrap().unwrap();
    let receipt = suspended
        .messages
        .iter()
        .rev()
        .find(|msg| msg.tool_call_id.as_deref() == Some(wait_id))
        .unwrap();
    assert_eq!(
        receipt.metadata.as_ref().unwrap()["subagent_wait_all"],
        true
    );
    for id in [&one, &two] {
        assert_eq!(state.session_inbox.inspect(id).await.unwrap().pending, 1);
    }
    assert_eq!(
        state
            .storage
            .list_child_run_statuses(&root.id)
            .await
            .unwrap()
            .len(),
        3
    );
    last.reply
        .send(LLMChunk::Token("third-ready-165".into()))
        .unwrap();
    let done = next_turn(&mut requests).await;
    assert_eq!(model_tool_result(&done, wait_id)["status"], "waiting");
    for token in ["first-ready-732", "second-ready-384", "third-ready-165"] {
        assert_eq!(
            done.messages
                .iter()
                .filter(|m| m.content.contains(token))
                .count(),
            1
        );
    }
    done.reply
        .send(LLMChunk::Token("Finished.".into()))
        .unwrap();
    wait_for_idle_child(&state, &root.id).await;
    let saved = state.storage.load_session(&root.id).await.unwrap().unwrap();
    assert_eq!(saved.last_run_status().as_deref(), Some("completed"));
    assert!(saved
        .agent_runtime_state
        .unwrap()
        .waiting_for_children
        .is_none());
    assert_eq!(
        state.session_inbox.inspect(&root.id).await.unwrap().pending,
        0
    );
    state.shutdown().await;
}

async fn open_parent(
    home: &Path,
) -> (
    web::Data<AppState>,
    Session,
    mpsc::UnboundedReceiver<native_work::ModelRequest>,
    native_work::ModelRequest,
) {
    let path = home.canonicalize().unwrap();
    let (send, mut requests) = mpsc::unbounded_channel();
    let provider = Arc::new(LocalProvider {
        requests: send,
        calls: AtomicUsize::new(0),
        max_requests: 24,
    });
    let state = web::Data::new(
        Box::pin(native_work::host_with_limits(
            &path,
            provider.clone(),
            20,
            3,
        ))
        .await,
    );
    let mut root = Session::new("parallel-parent", native_work::MODEL);
    root.set_workspace_path_meta(path.to_string_lossy().to_string());
    root.title = "Parallel review".into();
    root.title_generated = true;
    root.agent_runtime_state
        .get_or_insert_default()
        .set_permission_mode(bamboo_domain::SessionPermissionMode::Auto);
    state.storage.save_session(&root).await.unwrap();
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    owner_post!(
        app,
        "/api/v1/chat",
        &json!({"session_id":root.id, "message":"Run three checks in parallel and apply results as they arrive.", "model":native_work::MODEL}),
        StatusCode::ACCEPTED
    );
    let first = next_turn(&mut requests).await;
    let parent = discover_project_tool(&mut requests, first, "SubAgent").await;
    (state, root, requests, parent)
}

// Built-in instructions travel with the callable schema. Check the actual
// provider request so a missing or shortened description cannot hide the wait.
fn assert_command_wait_guidance(request: &native_work::ModelRequest) {
    let command = request
        .tools
        .iter()
        .find(|tool| tool.function.name == "exec_command")
        .expect("exec_command offered to the Root");
    let description = &command.function.description;
    let no_poll = "Do not poll a quiet handle repeatedly";
    for instruction in [
        "intent=wait",
        "the Host returns the result automatically",
        no_poll,
    ] {
        assert!(description.contains(instruction), "missing {instruction}");
    }
    assert!(
        !request
            .messages
            .iter()
            .any(|message| message.role == Role::System && message.content.contains(no_poll)),
        "command guidance duplicated in the system prompt"
    );
}

// Set BAMBOO_TEST_TEN_MINUTE_COMMAND=1 to run the same Host path with
// the original ten-minute duration. The ordinary suite uses a short sleep.
#[actix_web::test]
async fn quiet_command_resumes_after_one_wait_without_model_polls() {
    let home = tempfile::tempdir().unwrap();
    let (state, root, mut requests, parent) = open_parent(home.path()).await;
    assert_command_wait_guidance(&parent);
    let seconds = match std::env::var("BAMBOO_TEST_TEN_MINUTE_COMMAND").as_deref() {
        Ok("1") => 600,
        _ => 3,
    };
    let duration = Duration::from_secs(seconds);
    let started = std::time::Instant::now();
    model_tool(
        parent,
        "quiet-command",
        "exec_command",
        json!({"cmd": format!("sleep {seconds}"), "yield_time_ms": 250}),
    );
    let running = next_turn(&mut requests).await;
    assert_command_wait_guidance(&running);
    let command = model_tool_result(&running, "quiet-command");
    assert_eq!(command["status"], "running");
    let handle = command["session_id"]
        .as_str()
        .expect("running process handle");
    model_tool(
        running,
        "quiet-wait",
        "SubAgent",
        json!({"intent": "wait", "until": {
            "deadline_ms": (duration + WAIT).as_millis(),
            "conditions": [{"kind": "process_succeeded", "target": handle}]
        }}),
    );

    // Inspect the very next provider request. A polling or intermediate
    // turn must fail here, even if the command would eventually succeed.
    let resumed = tokio::time::timeout(duration + WAIT + WAIT, requests.recv())
        .await
        .expect("command did not resume the Root")
        .expect("provider stream closed");
    assert!(
        resumed.messages.iter().any(|message| {
            message.content.contains("Host condition result") && message.content.contains(handle)
        }),
        "expected the command receipt on the first resumed turn"
    );
    assert!(started.elapsed() >= duration);
    resumed
        .reply
        .send(LLMChunk::Token("Check complete.".into()))
        .unwrap();
    wait_for_idle_child(&state, &root.id).await;

    let saved = state.storage.load_session(&root.id).await.unwrap().unwrap();
    let calls: Vec<_> = saved
        .messages
        .iter()
        .filter_map(|message| message.tool_calls.as_ref())
        .flatten()
        .map(|call| call.function.name.as_str())
        .collect();
    assert_eq!(calls, ["exec_command", "SubAgent"]);
    let receipts: Vec<_> = saved
        .messages
        .iter()
        .filter_map(|message| message.metadata.as_ref()?.get("condition_receipt"))
        .collect();
    assert_eq!(receipts.len(), 1);
    let receipt = receipts[0];
    assert_eq!(receipt["request"]["conditions"][0]["target"], handle);
    assert_eq!(receipt["observations"], json!(["satisfied"]));
    assert_eq!(receipt["timed_out"], false);
    assert_eq!(receipt["satisfied"], true);
    assert_eq!(saved.last_run_status().as_deref(), Some("completed"));
    assert!(requests.try_recv().is_err());
    state.shutdown().await;
}

// Keep the check independent of the model's own Task status. The Host
// observes a real command in this Root, with no seeded receipt.
async fn start_report_check(root: &Session) -> String {
    use bamboo_agent_core::{Tool, ToolCtx};
    let mut context = ToolCtx::none("report-check");
    context.session_id = Some(Arc::from(root.id.as_str()));
    let ToolOutcome::Completed(command) = bamboo_tools::tools::ExecCommandTool::new()
        .invoke(json!({"cmd":"sleep 1","yield_time_ms":100}), context)
        .await
        .unwrap()
    else {
        panic!("Expected a non-interactive command")
    };
    let output: Value = serde_json::from_str(&command.result).unwrap();
    output["session_id"]
        .as_str()
        .expect("process handle")
        .to_owned()
}

async fn collect_report_check(root: &Session, handle: &str) {
    use bamboo_agent_core::{Tool, ToolCtx};
    let mut context = ToolCtx::none("report-output");
    context.session_id = Some(Arc::from(root.id.as_str()));
    let ToolOutcome::Completed(output) = bamboo_tools::tools::WriteStdinTool::new()
        .invoke(
            json!({"session_id":handle,"chars":"","yield_time_ms":5000}),
            context,
        )
        .await
        .unwrap()
    else {
        panic!("Expected a final process outcome")
    };
    assert_eq!(
        serde_json::from_str::<Value>(&output.result).unwrap()["exit_code"],
        0
    );
}

#[actix_web::test]
async fn condition_wait_survives_the_tool_boundary_and_exposes_delivery_without_polling() {
    let home = tempfile::tempdir().unwrap();
    let (state, root, mut requests, parent) = open_parent(home.path()).await;
    model_tool(
        parent,
        "plan",
        "Task",
        json!({"tasks":[{"id":"proof","content":"Verify report","status":"completed"}]}),
    );
    let ready = next_turn(&mut requests).await;
    model_tool(
        ready,
        "claim-only",
        "SubAgent",
        json!({"intent":"wait","until":{
        "deadline_ms":15000,"delivery":true,"conditions":[{"kind":"task_completed","target":"proof"}]}}),
    );
    let rejected = next_turn(&mut requests).await;
    assert!(rejected.messages.iter().any(|m| {
        m.tool_call_id.as_deref() == Some("claim-only")
            && m.tool_success == Some(false)
            && m.content.contains("independent delivery observation")
    }));
    let check = start_report_check(&root).await;
    model_tool(
        rejected,
        "wait-for-proof",
        "SubAgent",
        json!({"intent":"wait","until":{
        "deadline_ms":15000,"delivery":true,"conditions":[
            {"kind":"task_completed","target":"proof"},
            {"kind":"process_succeeded","target":check}
        ]}}),
    );
    let resumed = next_turn(&mut requests).await;
    collect_report_check(&root, &check).await;
    assert!(resumed.messages.iter().any(|m|m.content.contains("Host condition result")&&m.content.contains("satisfied")), "wait receipt {:?}",resumed.messages.iter().filter(|m|m.tool_call_id.as_deref()==Some("wait-for-proof")).map(|m|&m.content).collect::<Vec<_>>());
    resumed
        .reply
        .send(LLMChunk::Token("Report verified".into()))
        .unwrap();
    wait_for_idle_child(&state, &root.id).await;
    let session = state.storage.load_session(&root.id).await.unwrap().unwrap();
    let snapshot = bamboo_orchestration::status::snapshot(&session, chrono::Utc::now());
    assert_eq!(snapshot["delivery_status"], "verified", "{snapshot}");
    assert!(snapshot["wait"].is_null());
    assert_eq!(
        session
            .messages
            .iter()
            .filter(|m| m
                .metadata
                .as_ref()
                .is_some_and(|v| v["condition_receipt"].is_object()))
            .count(),
        1
    );
    state.shutdown().await;
}

#[actix_web::test]
async fn child_time_limit_expires_only_the_selected_local_child() {
    let home = tempfile::tempdir().unwrap();
    let (state, _, mut requests, parent) = open_parent(home.path()).await;
    model_tool(
        parent,
        "ordinary",
        "SubAgent",
        json!({"message":"Review the first file"}),
    );
    let (parent, sibling) = parent_and_child_turns(&mut requests, "ordinary").await;
    let ordinary = model_tool_result(&parent, "ordinary")["actor_id"]
        .as_str()
        .unwrap()
        .to_owned();

    model_tool(
        parent,
        "bounded",
        "SubAgent",
        json!({"message":"Review the second file","max_total_secs":5}),
    );
    // Hold both provider replies until the bounded run times out.
    let (parent, _held) = parent_and_child_turns(&mut requests, "bounded").await;
    let bounded = model_tool_result(&parent, "bounded")["actor_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(ordinary, bounded);
    wait_for_idle_child(&state, &bounded).await;
    let saved = state.storage.load_session(&bounded).await.unwrap().unwrap();
    assert_eq!(saved.last_run_status().as_deref(), Some("timeout"));
    assert!(saved.last_run_error().unwrap().contains("max_total_secs=5"));
    assert!(
        state
            .session_activation_router
            .has_activation_owner_or_reservation(&ordinary)
            .await
    );
    sibling
        .reply
        .send(LLMChunk::Token("First review done".into()))
        .unwrap();
    wait_for_idle_child(&state, &ordinary).await;
    let saved = state
        .storage
        .load_session(&ordinary)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.last_run_status().as_deref(), Some("completed"));
    parent
        .reply
        .send(LLMChunk::Token("Reviews accounted for".into()))
        .unwrap();
    state.shutdown().await;
}

#[actix_web::test]
async fn explicit_write_claim_blocks_an_overlapping_launch_and_releases_after_completion() {
    let home = tempfile::tempdir().unwrap();
    let (state, _, mut requests, parent) = open_parent(home.path()).await;
    model_tool(
        parent,
        "first",
        "SubAgent",
        json!({"message":"Review src","write_paths":["src"]}),
    );
    let (owner, child) = parent_and_child_turns(&mut requests, "first").await;
    let first = model_tool_result(&owner, "first")["actor_id"]
        .as_str()
        .unwrap()
        .to_owned();
    model_tool(
        owner,
        "duplicate",
        "SubAgent",
        json!({"message":"Review main","write_paths":["src/main.rs"]}),
    );
    let declined = next_turn(&mut requests).await;
    assert!(
        declined
            .messages
            .iter()
            .any(|m| m.tool_call_id.as_deref() == Some("duplicate")
                && m.content.contains("write_scope_busy")),
        "{:?}",
        declined
            .messages
            .iter()
            .filter(|m| m.tool_call_id.as_deref() == Some("duplicate"))
            .map(|m| &m.content)
            .collect::<Vec<_>>()
    );
    child.reply.send(LLMChunk::Token("done".into())).unwrap();
    wait_for_idle_child(&state, &first).await;
    model_tool(
        declined,
        "new",
        "SubAgent",
        json!({"message":"Review main","write_paths":["src/main.rs"]}),
    );
    let (parent, child) = parent_and_child_turns(&mut requests, "new").await;
    assert!(model_tool_result(&parent, "new")["actor_id"].is_string());
    // The previous writer has ended, but reactivating it through a targeted
    // follow-up must not race with the new owner. The message stays durable.
    model_tool(
        parent,
        "follow-up",
        "SubAgent",
        json!({"target":first,"message":"Please review src again."}),
    );
    let parent = next_turn(&mut requests).await;
    assert_eq!(model_tool_result(&parent, "follow-up")["actor_id"], first);
    assert!(
        !state
            .session_activation_router
            .has_activation_owner_or_reservation(&first)
            .await
    );
    assert!(state.session_inbox.inspect(&first).await.unwrap().pending > 0);
    child
        .reply
        .send(LLMChunk::Token("reviewed".into()))
        .unwrap();
    parent.reply.send(LLMChunk::Token("thanks".into())).unwrap();
    state.shutdown().await;
}

#[actix_web::test]
async fn condition_wait_exposes_its_deadline_and_duplicate_boot_recovery_resumes_once() {
    let home = tempfile::tempdir().unwrap();
    let (state, root, mut requests, parent) = open_parent(home.path()).await;
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    model_tool(
        parent,
        "plan",
        "Task",
        json!({"tasks":[{"id":"proof","content":"Verify report","status":"pending"}]}),
    );
    let check = start_report_check(&root).await;
    model_tool(
        next_turn(&mut requests).await,
        "waiting",
        "SubAgent",
        json!({"intent":"wait","until":{
        "deadline_ms":4500,"delivery":true,"conditions":[
            {"kind":"task_completed","target":"proof"},
            {"kind":"process_succeeded","target":check}
        ]}}),
    );
    let uri = format!("/api/v1/sessions/{}/orchestration", root.id);
    let observe = || {
        test::TestRequest::get()
            .uri(&uri)
            .peer_addr("127.0.0.1:5700".parse().unwrap())
            .to_request()
    };
    let snapshot: Value = tokio::time::timeout(WAIT, async {
        loop {
            let status: Value = test::call_and_read_body_json(&app, observe()).await;
            if status["wait"].is_object() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(snapshot["wait"]["reason"], "conditions");
    assert_eq!(snapshot["wait"]["waited_on"], json!(["proof", check]));
    let saved = state.storage.load_session(&root.id).await.unwrap().unwrap();
    let summary = bamboo_orchestration::status::bounded_wait(&saved, chrono::Utc::now()).unwrap();
    assert_eq!(summary["wait"]["reason"], "conditions");
    assert_eq!(
        summary["wait"]["next_deadline"],
        snapshot["wait"]["next_deadline"]
    );
    assert!(!summary.to_string().contains("proof"));
    assert!(summary["wait"].get("until").is_none());
    assert!(snapshot["wait"]["next_deadline"].is_string());
    assert_eq!(snapshot["delivery_status"], "awaiting_evidence");
    let stop = tokio_util::sync::CancellationToken::new();
    state
        .child_completion_coordinator
        .spawn_child_wait_watchdog_until(stop.clone());
    let resumed = next_turn(&mut requests).await;
    stop.cancel();
    assert!(resumed
        .messages
        .iter()
        .any(|m| m.content.contains("Host condition result") && m.content.contains("pending")));
    resumed
        .reply
        .send(LLMChunk::Token("The requirement remains open".into()))
        .unwrap();
    wait_for_idle_child(&state, &root.id).await;
    let snapshot: Value = test::call_and_read_body_json(&app, observe()).await;
    collect_report_check(&root, &check).await;
    assert_eq!(snapshot["last_wait"]["timed_out"], true, "{snapshot}");
    assert_eq!(
        snapshot["last_wait"]["observations"],
        json!(["pending", "satisfied"])
    );
    assert_eq!(snapshot["delivery_status"], "completed_with_open_loops");
    let session = state.storage.load_session(&root.id).await.unwrap().unwrap();
    assert_eq!(
        session
            .messages
            .iter()
            .filter(|m| m
                .metadata
                .as_ref()
                .is_some_and(|v| v["condition_receipt"].is_object()))
            .count(),
        1
    );
    state.shutdown().await;
}
