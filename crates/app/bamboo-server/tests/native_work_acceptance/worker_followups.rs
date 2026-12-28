//! The Manager reuses independent Workers across turns and a Host restart.
use super::*;

const TOOL: &str = "project_manager_work";
use bamboo_tools::permission::{PermissionRule, PermissionType};

macro_rules! read_goals {
    ($app:ident, $route:expr) => {{
        let response = test::call_service(
            &$app,
            test::TestRequest::get()
                .uri($route)
                .peer_addr("127.0.0.1:5700".parse().unwrap())
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        test::read_body_json::<Value, _>(response).await
    }};
}

pub(super) fn grant_batch(state: &AppState, manager: &Session) {
    state
        .permission_checker
        .permission_config()
        .unwrap()
        .grant_scoped_session_permission(
            &manager.id,
            PermissionType::ExecuteCommand,
            "project_manager_work followup_sessions",
        );
}

async fn settled(state: &AppState, id: &str) {
    tokio::time::timeout(WAIT, async {
        loop {
            if !state
                .session_activation_router
                .has_activation_owner_or_reservation(id)
                .await
                && state
                    .storage
                    .load_session(id)
                    .await
                    .unwrap()
                    .unwrap()
                    .last_run_status()
                    .as_deref()
                    == Some("completed")
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}

async fn next(
    received: &mut mpsc::UnboundedReceiver<native_work::ModelRequest>,
) -> native_work::ModelRequest {
    tokio::time::timeout(WAIT, received.recv())
        .await
        .unwrap()
        .unwrap()
}

fn followup(session: &Value, message: &str) -> Value {
    json!({
        "session_id":session["session_id"], "target_ref":session["followup_ref"],
        "operation_id":uuid::Uuid::new_v4(), "message":message,
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PreviousActivity {
    ScanWithReceipt,
    IdleScan,
    IdleGoal,
}

fn restart_project(state: &AppState, root: &Path, name: &str) -> bamboo_domain::ProjectId {
    // These Managers wake before any chat has supplied an explicit workspace.
    // Root execution must resolve a configured Project folder on both Hosts.
    let workspace = root.join("project");
    std::fs::create_dir(&workspace).unwrap();
    state
        .project_store
        .create_with_project_path(name, None, workspace.to_string_lossy(), vec![])
        .unwrap()
        .id
}

async fn queue_manager_report(
    state: &AppState,
    binding: &bamboo_domain::ProjectManagerBinding,
) -> u64 {
    use bamboo_domain::{
        SessionMessageBody, SessionMessageContent, SessionMessageEnvelope, SessionMessageId,
        SessionMessageKind, SessionMessageSource, SessionRuntimeInstruction,
    };
    let manager = binding.session_id.to_string();
    state
        .session_inbox
        .trigger_runtime_for_target(
            &SessionMessageEnvelope {
                id: SessionMessageId::stable("project_scan_dispatched_v1", &json!(manager)),
                target_session_id: manager,
                source: SessionMessageSource::Runtime {
                    subsystem: "project_scan".into(),
                },
                kind: SessionMessageKind::RuntimeInstruction,
                body: SessionMessageBody::RuntimeInstruction(SessionRuntimeInstruction {
                    instruction: "project_scan_dispatched_v1".into(),
                    content: Some(SessionMessageContent::text(
                        "Prior project dispatch report.",
                    )),
                    data: None,
                    provider_message: None,
                }),
                created_at: chrono::Utc::now(),
                thread_id: None,
                in_reply_to: None,
                attempt: None,
                correlation_id: None,
            },
            binding.created_at,
        )
        .await
        .unwrap()
        .generation
}

#[actix_web::test]
async fn restarting_a_scan_does_not_release_an_existing_manager_inbox() {
    Box::pin(verify_manager_hold(PreviousActivity::ScanWithReceipt)).await;
}

#[actix_web::test]
async fn an_idle_manager_with_prior_scan_holds_new_inbox_after_reading_goals() {
    Box::pin(verify_manager_hold(PreviousActivity::IdleScan)).await;
}

#[actix_web::test]
async fn an_idle_manager_with_prior_goal_holds_new_inbox_without_a_scan() {
    Box::pin(verify_manager_hold(PreviousActivity::IdleGoal)).await;
}

async fn verify_manager_hold(previous: PreviousActivity) {
    use bamboo_domain::SessionActivationPort;
    let scan_enabled = previous != PreviousActivity::IdleGoal;
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let (requests, mut received) = mpsc::unbounded_channel();
    let provider = Arc::new(LocalProvider {
        requests,
        calls: AtomicUsize::new(0),
        max_requests: if scan_enabled { 2 } else { 3 },
    });
    let (project, binding, prior_receipt, other) = {
        let state = web::Data::new(Box::pin(host(&root, provider.clone())).await);
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(bamboo_server::configure_routes),
        )
        .await;
        let project = restart_project(&state, &root, "Old manager receipt");
        let other = state.project_store.create("Idle project", None).unwrap().id;
        owner_post!(
            app,
            &format!("/api/v1/projects/{other}/manager"),
            &json!({}),
            StatusCode::OK
        );
        if scan_enabled {
            owner_post!(
                app,
                &format!("/api/v1/projects/{project}/scan"),
                &json!({"action":"enable"}),
                StatusCode::OK
            );
        } else {
            let route = format!("/api/v1/projects/{project}/goals");
            let initial = read_goals!(app, &route);
            owner_post!(
                app,
                &format!("{route}/actions"),
                &json!({"action":"start","expected_revision":initial["revision"],
                    "objective":"Track delivery","acceptance":"Owner checks the release","language":"en"}),
                StatusCode::OK
            );
            // Complete one real private check. Its cooldown keeps the next
            // model turn attributable to the new Inbox receipt alone.
            let check = next(&mut received).await;
            assert!(check.tools.is_empty());
            check
                .reply
                .send(LLMChunk::Token(
                    json!({
                        "action":"progress","progress":"Review pending","next_minutes":30,
                        "next_reason":"Check delivery"
                    })
                    .to_string(),
                ))
                .unwrap();
            tokio::time::timeout(WAIT, async {
                loop {
                    let goal = read_goals!(app, &route);
                    assert_eq!(goal["goal"]["status"], "active", "{goal}");
                    if goal["goal"]["progress"] == "Review pending" {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .expect("the active goal recorded its private check");
        }
        let binding = state
            .project_store
            .get(&project)
            .unwrap()
            .project_manager
            .unwrap();
        state.shutdown().await;
        let prior_receipt = if previous == PreviousActivity::ScanWithReceipt {
            // A crash after durable admission but before router activation.
            Some(queue_manager_report(&state, &binding).await)
        } else {
            None
        };
        (project, binding, prior_receipt, other)
    };
    let manager = binding.session_id.to_string();
    let state = web::Data::new(Box::pin(host(&root, provider)).await);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let route = format!("/api/v1/projects/{project}/goals");
    let ordinary = read_goals!(app, &format!("/api/v1/projects/{other}/goals"));
    assert_eq!(ordinary["activity"]["paused"], false, "{ordinary}");
    if prior_receipt.is_none() {
        assert_eq!(
            state.session_inbox.inspect(&manager).await.unwrap().pending,
            0
        );
    }
    let old = read_goals!(app, &route);
    assert_eq!(old["activity"]["scan_enabled"], scan_enabled);
    assert_eq!(old["activity"]["paused"], true);
    assert_eq!(old["activity"]["needs_resume"], true);
    if scan_enabled {
        let scan = owner_post!(
            app,
            &format!("/api/v1/projects/{project}/scan"),
            &json!({"action":"resume"}),
            StatusCode::OK
        );
        assert_eq!(scan["mode"], "enabled");
    } else {
        assert_eq!(old["goal"]["status"], "active");
    }
    let held = read_goals!(app, &route);
    assert_eq!(held["activity"]["needs_resume"], true);
    let generation = match prior_receipt {
        Some(generation) => generation,
        None => queue_manager_report(&state, &binding).await,
    };
    state
        .session_activation_router
        .request_activation(&manager, generation)
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(400), received.recv())
            .await
            .is_err()
    );
    assert!(state
        .session_inbox
        .inspect(&manager)
        .await
        .unwrap()
        .activation_pending());
    owner_post!(
        app,
        &format!("{route}/actions"),
        &json!({"action":"resume_activity","expected_revision":held["revision"]}),
        StatusCode::OK
    );
    let wake = next(&mut received).await;
    assert!(wake
        .messages
        .iter()
        .any(|m| m.content.contains("Prior project dispatch report.")));
    wake.reply
        .send(LLMChunk::Token("Reviewed.".into()))
        .unwrap();
    settled(&state, &manager).await;
    assert_eq!(
        state.session_inbox.inspect(&manager).await.unwrap().pending,
        0
    );
    let active = read_goals!(app, &route);
    owner_post!(
        app,
        &format!("{route}/actions"),
        &json!({"action":"pause_activity","expected_revision":active["revision"]}),
        StatusCode::OK
    );
    owner_post!(
        app,
        "/api/v1/chat",
        &json!({"session_id":manager,"message":"Explicit owner question.","model":native_work::MODEL}),
        StatusCode::ACCEPTED
    );
    let manual = next(&mut received).await;
    assert!(manual
        .messages
        .iter()
        .any(|m| m.content.contains("Explicit owner question.")));
    manual
        .reply
        .send(LLMChunk::Token("Answered.".into()))
        .unwrap();
    settled(&state, &manager).await;
    assert_eq!(read_goals!(app, &route)["activity"]["paused"], true);
    state.shutdown().await;
}

#[actix_web::test]
async fn a_saved_manager_condition_remains_armed_until_explicit_project_resume() {
    use bamboo_domain::{
        AgentRuntimeState, AgentStatusState, ConditionSuspension, SuspensionState,
    };
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let (requests, mut received) = mpsc::unbounded_channel();
    let provider = Arc::new(LocalProvider {
        requests,
        calls: AtomicUsize::new(0),
        max_requests: 2,
    });
    let (project, manager) = {
        let state = web::Data::new(Box::pin(host(&root, provider.clone())).await);
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(bamboo_server::configure_routes),
        )
        .await;
        let project = restart_project(&state, &root, "Old condition");
        let opened = owner_post!(
            app,
            &format!("/api/v1/projects/{project}/manager"),
            &json!({}),
            StatusCode::OK
        );
        let mut manager = state
            .storage
            .load_session(opened["session_id"].as_str().unwrap())
            .await
            .unwrap()
            .unwrap();
        state.shutdown().await;
        // The saved condition timed out while the Host was closed.
        let registered_at = chrono::Utc::now() - chrono::Duration::seconds(2);
        let mut runtime = AgentRuntimeState::new("saved-manager-wait");
        runtime.status = AgentStatusState::Suspended;
        runtime.suspension = Some(SuspensionState {
            reason: "waiting_for_conditions".into(),
            suspended_at: registered_at,
            resumable: true,
            hook_point: Some("AfterToolExecution".into()),
        });
        runtime.waiting_for_conditions = Some(Box::new(ConditionSuspension {
            request: serde_json::from_value(json!({
                "deadline_ms":1000, "conditions":[{"kind":"task_completed", "target":"export"}]
            }))
            .unwrap(),
            registered_at,
        }));
        manager.set_last_run_status("suspended");
        manager.metadata.insert(
            "runtime.suspend_reason".into(),
            "waiting_for_conditions".into(),
        );
        manager.metadata.insert(
            "agent.runtime.state".into(),
            serde_json::to_string(&runtime).unwrap(),
        );
        manager.agent_runtime_state = Some(runtime);
        state.storage.save_session(&manager).await.unwrap();
        (project, manager.id)
    };
    let state = web::Data::new(Box::pin(host(&root, provider)).await);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let route = format!("/api/v1/projects/{project}/goals");
    let held = read_goals!(app, &route);
    assert_eq!(held["activity"]["needs_resume"], true, "{held}");
    assert!(
        tokio::time::timeout(Duration::from_millis(400), received.recv())
            .await
            .is_err()
    );
    assert!(state
        .storage
        .load_session(&manager)
        .await
        .unwrap()
        .unwrap()
        .has_runtime_wait());
    owner_post!(
        app,
        &format!("{route}/actions"),
        &json!({"action":"resume_activity", "expected_revision":held["revision"]}),
        StatusCode::OK
    );
    let wake = next(&mut received).await;
    wake.reply
        .send(LLMChunk::Token("Timeout reviewed.".into()))
        .unwrap();
    settled(&state, &manager).await;
    let saved = state.storage.load_session(&manager).await.unwrap().unwrap();
    assert!(!saved.has_runtime_wait());
    assert_eq!(
        saved
            .messages
            .iter()
            .filter_map(|m| m.metadata.as_ref()?.get("condition_receipt"))
            .count(),
        1
    );
    state.shutdown().await;
}

#[actix_web::test]
async fn project_manager_continues_three_workers_without_replacing_or_repeating_them() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let (requests, mut received) = mpsc::unbounded_channel();
    let provider = Arc::new(LocalProvider {
        requests,
        calls: AtomicUsize::new(0),
        max_requests: 7,
    });
    let mut ids = Vec::new();
    let manager_id = {
        let state = web::Data::new(Box::pin(host(&root, provider.clone())).await);
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(bamboo_server::configure_routes),
        )
        .await;
        let workspace = root.join("project");
        std::fs::create_dir(&workspace).unwrap();
        let project = state
            .project_store
            .create_with_project_path("Worker reuse", None, workspace.to_string_lossy(), vec![])
            .unwrap();
        let opened = owner_post!(
            app,
            &format!("/api/v1/projects/{}/manager", project.id),
            &json!({}),
            StatusCode::OK
        );
        let manager = state
            .storage
            .load_session(opened["session_id"].as_str().unwrap())
            .await
            .unwrap()
            .unwrap();
        for lane in ["red", "blue", "green"] {
            let create = json!({"action":"create_session","title":lane,"message":format!("Check {lane}."),"operation_id":uuid::Uuid::new_v4()});
            let first = project_tool(&state, &manager, TOOL, create, true).await;
            let id = first["target_session_id"].as_str().unwrap().to_owned();
            next(&mut received)
                .await
                .reply
                .send(LLMChunk::Token(format!("Checkpoint {lane}.")))
                .unwrap();
            settled(&state, &id).await;
            // One Worker predates first-input metadata. Reuse must still
            // verify the original creation message and permanent receipt.
            if lane == "green" {
                let mut legacy = state.storage.load_session(&id).await.unwrap().unwrap();
                let removed = legacy
                    .metadata
                    .remove(bamboo_orchestration::managed_session::project_worker::FIRST_INPUT_KEY)
                    .unwrap();
                assert_eq!(removed, first["receipt_id"]);
                state.storage.save_session(&legacy).await.unwrap();
            }
            ids.push(id);
        }
        drop(app);
        state.shutdown().await;
        manager.id
    };

    let state = web::Data::new(Box::pin(host(&root, provider.clone())).await);
    let manager = state
        .storage
        .load_session(&manager_id)
        .await
        .unwrap()
        .unwrap();
    let list = json!({"action":"list_sessions"});
    let page = project_tool(&state, &manager, TOOL, list.clone(), true).await;
    let sessions = page["sessions"].as_array().unwrap();
    assert_eq!(sessions.len(), 3);
    assert_eq!(page["worker_agenda"]["review_result"], json!([0, 1, 2]));
    let mut items: Vec<_> = ids
        .iter()
        .zip(["red", "blue", "green"])
        .map(|(id, lane)| {
            let row = sessions
                .iter()
                .find(|row| row["session_id"] == *id)
                .unwrap();
            assert!(row["followup_ref"].is_string(), "{row}");
            assert_eq!(row["worker_match"]["route"], "continue_assignment", "{row}");
            followup(row, &format!("Continue {lane}."))
        })
        .collect();
    let original = items[1].clone();
    items[1]["target_ref"] = items[0]["target_ref"].clone();
    let batch = json!({"action":"followup_sessions","instructions":items});
    let mut plan_manager = manager.clone();
    plan_manager
        .agent_runtime_state
        .get_or_insert_default()
        .plan_mode = Some(
        serde_json::from_value(
            json!({"entered_at":chrono::Utc::now(),"pre_permission_mode":"default"}),
        )
        .unwrap(),
    );
    let plan = invoke_project_tool(&state, &plan_manager, TOOL, batch.clone()).await;
    assert!(
        matches!(plan, Err(bamboo_agent_core::tools::ToolError::Execution(message)) if message.contains("Plan mode"))
    );
    grant_batch(&state, &manager);
    let unnamed = invoke_project_tool(
        &state,
        &manager,
        TOOL,
        json!(["followup_sessions", [original]]),
    )
    .await;
    assert!(
        unnamed.is_err()
            || matches!(unnamed, Ok(ToolOutcome::Completed(ref result)) if !result.success)
    );
    assert_eq!(
        state.session_inbox.inspect(&ids[1]).await.unwrap().pending,
        0
    );
    let positional = json!([
        ids[1],
        original["target_ref"],
        uuid::Uuid::new_v4(),
        "Hidden duplicate",
        null
    ]);
    let malformed = project_tool(
        &state,
        &manager,
        TOOL,
        json!({"action":"followup_sessions","instructions":[positional,positional]}),
        false,
    )
    .await;
    assert!(malformed["results"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row["code"] == "invalid_instruction"));
    let repeated = project_tool(
        &state,
        &manager,
        TOOL,
        json!({"action":"followup_sessions","instructions":[original,original]}),
        false,
    )
    .await;
    assert!(repeated["results"]
        .as_array()
        .unwrap()
        .iter()
        .all(|r| r["code"] == "duplicate_session"));
    assert!(invoke_project_tool(
        &state,
        &manager,
        TOOL,
        json!({"action":"followup_sessions","instructions":vec![original.clone();9]}),
    )
    .await
    .is_err());
    let reports = project_tool(&state, &manager, TOOL, batch.clone(), true).await;
    assert_eq!(reports["admitted_count"], 2, "{reports}");
    assert_eq!(reports["results"][1]["code"], "stale_target");
    let mut active = Vec::new();
    for _ in 0..2 {
        let request = next(&mut received).await;
        assert_eq!(capabilities(&request)["role"], "worker");
        let lane = ["red", "green"]
            .into_iter()
            .find(|lane| {
                request
                    .messages
                    .iter()
                    .any(|m| m.content.contains(&format!("Continue {lane}.")))
            })
            .unwrap();
        assert!(request
            .messages
            .iter()
            .any(|m| m.content.contains(&format!("Checkpoint {lane}."))));
        active.push((lane, request));
    }
    use bamboo_domain::{ConditionWait, Observation};
    use bamboo_engine::session_app::child_completion_coordinator::HostConditions;
    let watching = project_tool(
        &state,
        &manager,
        TOOL,
        json!({"action":"inspect_sessions","session_ids":ids}),
        true,
    )
    .await;
    // Blue's deliberately mismatched follow-up was refused. Only red and
    // green started another run. Blue still has its first result for review.
    assert_eq!(watching["worker_agenda"]["wait_for_change"], json!([0, 2]));
    assert_eq!(watching["worker_agenda"]["review_result"], json!([1]));
    let conditions: Vec<_> = watching["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["wait_condition"].clone())
        .collect();
    let wait: ConditionWait =
        serde_json::from_value(json!({"mode":"any","deadline_ms":30000,"conditions":conditions}))
            .unwrap();
    let mut observations = vec![Observation::Unavailable; 3];
    state
        .tickets
        .observe(&manager, &wait, &mut observations, &mut Default::default())
        .await;
    assert_eq!(observations, [Observation::Pending; 3], "{watching}");
    active.sort_by_key(|(lane, _)| *lane);
    let (_, red) = active.pop().unwrap();
    active
        .pop()
        .unwrap()
        .1
        .reply
        .send(LLMChunk::Token("Green done".into()))
        .unwrap();
    settled(&state, &ids[2]).await;
    state
        .tickets
        .observe(&manager, &wait, &mut observations, &mut Default::default())
        .await;
    assert_eq!(
        observations,
        [
            Observation::Pending,
            Observation::Pending,
            Observation::Satisfied
        ]
    );
    let receipt =
        bamboo_orchestration::conditions::decision(&wait, observations, chrono::Utc::now(), false)
            .unwrap();
    assert!(receipt.satisfied);

    let read = project_tool(
        &state,
        &manager,
        TOOL,
        json!({"action":"read_session","session_id":ids[0]}),
        true,
    )
    .await;
    let worker = &read["session"];
    let mut correction = followup(worker, "Use the corrected red criteria.");
    assert!(worker["running_run_id"].is_string(), "{worker}");
    correction["expected_run_id"] = worker["running_run_id"].clone();
    let recover = json!({"action":"followup_sessions","instructions":[correction,original]});
    let permissions = state.permission_checker.permission_config().unwrap();
    for resource in [
        "session_message steer",
        "session_message send",
        &format!("session_control followup {}", ids[1]),
    ] {
        permissions.add_rule(PermissionRule::new(
            PermissionType::ExecuteCommand,
            resource,
            false,
        ));
        let denied = invoke_project_tool(&state, &manager, TOOL, recover.clone()).await;
        assert!(denied.is_err(), "must enforce {resource}");
        assert!(permissions.remove_rule(PermissionType::ExecuteCommand, resource));
    }
    let mut guidance =
        bamboo_domain::SessionMessageEnvelope::user_input(&ids[0], "Wait for my review.");
    guidance.correlation_id = Some("session-guidance".into());
    state.session_inbox.deliver(&guidance).await.unwrap();
    let blocked = project_tool(
        &state,
        &manager,
        TOOL,
        json!({"action":"followup_sessions","instructions":[correction]}),
        false,
    )
    .await;
    assert_eq!(
        blocked["results"][0]["code"], "pending_human_input",
        "{blocked}"
    );
    assert!(state
        .session_inbox
        .cancel_guidance(&ids[0], &guidance.id)
        .await
        .unwrap());
    let mixed = project_tool(&state, &manager, TOOL, recover, true).await;
    assert_eq!(mixed["admitted_count"], 2, "{mixed}");
    let blue = next(&mut received).await;
    assert!(blue
        .messages
        .iter()
        .any(|m| m.content.contains("Continue blue.")));
    blue.reply
        .send(LLMChunk::Token("Blue done".into()))
        .unwrap();
    settled(&state, &ids[1]).await;
    // Two outcomes are actionable even though the corrected Worker still runs.
    let selected = json!({"action":"inspect_sessions",
        "session_ids":[ids[2],ids[0],ids[1],ids[2],"gone",manager.id]});
    let ready = project_tool(&state, &manager, TOOL, selected.clone(), true).await;
    assert_eq!(
        ready["worker_agenda"],
        json!({
            "review_result":[0,2], "wait_for_change":[1], "route_input":[], "inspect_status":[]
        })
    );
    assert_eq!(ready["sessions"][3]["index"], 3);
    assert_eq!(ready["sessions"][3]["next_action"], "review_result");
    let again = project_tool(&state, &manager, TOOL, selected, true).await;
    assert_eq!(again["worker_agenda"], ready["worker_agenda"]);
    model_tool(
        red,
        "progress",
        "Task",
        json!({"tasks":[{"id":"checked","content":"Check color","status":"completed"}]}),
    );
    let corrected = next(&mut received).await;
    assert!(corrected
        .messages
        .iter()
        .any(|m| m.content.contains("Use the corrected red criteria.")));
    corrected
        .reply
        .send(LLMChunk::Token("Red done".into()))
        .unwrap();
    for id in &ids {
        settled(&state, id).await;
    }
    correction["operation_id"] = json!(uuid::Uuid::new_v4());
    let late = project_tool(
        &state,
        &manager,
        TOOL,
        json!({"action":"followup_sessions","instructions":[correction]}),
        false,
    )
    .await;
    assert_eq!(late["results"][0]["code"], "target_run_changed", "{late}");
    state.shutdown().await;
    drop(state);
    let state = web::Data::new(Box::pin(host(&root, provider.clone())).await);
    let manager = state
        .storage
        .load_session(&manager_id)
        .await
        .unwrap()
        .unwrap();
    let progress = project_tool(
        &state,
        &manager,
        TOOL,
        json!({"action":"inspect_sessions","session_ids":[ids[2],"gone",ids[1],ids[0]]}),
        true,
    )
    .await;
    for (index, label) in [(0, "Green done"), (2, "Blue done"), (3, "Red done")] {
        let row = &progress["sessions"][index];
        assert_eq!(row["latest_visible_message"]["content"], label, "{row}");
        assert!(row["running_run_id"].is_null());
        assert_eq!(row["last_persisted_run_status"], "completed");
    }
    assert_eq!(progress["sessions"][1]["available"], false);
    assert_eq!(progress["worker_agenda"]["review_result"], json!([0, 2, 3]));
    grant_batch(&state, &manager);
    // Lose the activation after the durable write. The Worker then pauses
    // before a retry, so its pending receipt must not be marked consumed.
    let gate = Arc::new(HeldActivation {
        real: None,
        abandon_prepared: false,
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
        calls: AtomicUsize::new(0),
    });
    gate.release.notify_one();
    state.session_activation_router.set_spawner(gate).await;
    let queued = json!({"action":"followup_sessions","instructions":[followup(&progress["sessions"][0],"Review green later.")]});
    let pending = project_tool(&state, &manager, TOOL, queued.clone(), true).await;
    assert_eq!(
        pending["results"][0]["activation"], "activation_retry_required",
        "{pending}"
    );
    let mut old_selection = queued.clone();
    old_selection["instructions"][0]["target_ref"] =
        progress["sessions"][3]["followup_ref"].clone();
    let observed = project_tool(&state, &manager, TOOL, old_selection, true).await;
    assert_eq!(
        observed["results"][0]["message_id"],
        pending["results"][0]["message_id"]
    );
    assert_eq!(
        observed["results"][0]["activation"], "pending_activation_deferred",
        "{observed}"
    );
    let mut paused = state.storage.load_session(&ids[2]).await.unwrap().unwrap();
    paused.set_pending_question(
        "question".into(),
        "ask_user".into(),
        "Choose".into(),
        vec![],
        true,
    );
    paused.set_last_run_status("awaiting_response");
    state.storage.save_session(&paused).await.unwrap();
    let prompted = project_tool(
        &state,
        &manager,
        TOOL,
        json!({"action":"inspect_sessions","session_ids":[ids[2]]}),
        true,
    )
    .await;
    let row = &prompted["sessions"][0];
    assert!(row["followup_ref"].is_null());
    assert_eq!(row["next_action"], "route_input");
    assert_eq!(prompted["worker_agenda"]["route_input"], json!([0]));
    assert_eq!(prompted["worker_agenda"]["wait_for_change"], json!([]));
    assert_eq!(row["pending_input"]["kind"], "question");
    assert_eq!(row["pending_input"]["session_id"], ids[2]);
    assert_eq!(
        row["scoped_action_v2"]["responsible"],
        "authorized_session_user"
    );
    assert_eq!(row["scoped_action_v2"]["allowed"], false);
    assert_eq!(row["wait_condition"]["kind"], "worker_changed");
    assert!(!row["wait_condition"].to_string().contains("Choose"));

    let retried = project_tool(&state, &manager, TOOL, queued, true).await;
    assert_eq!(
        retried["results"][0]["message_id"],
        pending["results"][0]["message_id"]
    );
    assert_eq!(
        retried["results"][0]["activation"], "pending_activation_deferred",
        "{retried}"
    );
    assert_eq!(
        state.session_inbox.inspect(&ids[2]).await.unwrap().pending,
        1
    );
    let mut fresh = batch["instructions"][2].clone();
    fresh["operation_id"] = json!(uuid::Uuid::new_v4());
    let blocked = project_tool(
        &state,
        &manager,
        TOOL,
        json!({"action":"followup_sessions","instructions":[fresh]}),
        false,
    )
    .await;
    assert_eq!(
        blocked["results"][0]["code"], "awaiting_response",
        "{blocked}"
    );
    // A lost response can be recovered under a new Plan overlay. The same
    // stale selection must not publish a new instruction or wake the Worker.
    let mut planned = state.storage.load_session(&ids[0]).await.unwrap().unwrap();
    planned
        .agent_runtime_state
        .get_or_insert_default()
        .plan_mode = Some(
        serde_json::from_value(
            json!({"entered_at":chrono::Utc::now(),"pre_permission_mode":"default"}),
        )
        .unwrap(),
    );
    state.storage.save_session(&planned).await.unwrap();
    let mut stale = batch["instructions"][0].clone();
    stale["operation_id"] = json!(uuid::Uuid::new_v4());
    let rejected = project_tool(
        &state,
        &manager,
        TOOL,
        json!({"action":"followup_sessions","instructions":[stale]}),
        false,
    )
    .await;
    assert_eq!(rejected["results"][0]["code"], "stale_target", "{rejected}");
    let replay = project_tool(&state, &manager, TOOL, batch.clone(), true).await;
    for i in [0, 2] {
        assert_eq!(
            replay["results"][i]["message_id"],
            reports["results"][i]["message_id"]
        );
        assert_eq!(replay["results"][i]["activation"], "delivery_not_pending");
    }
    let mut changed = batch["instructions"][0].clone();
    changed["message"] = json!("Different payload.");
    let conflict = project_tool(
        &state,
        &manager,
        TOOL,
        json!({"action":"followup_sessions","instructions":[changed]}),
        false,
    )
    .await;
    assert_eq!(conflict["results"][0]["admitted"], false, "{conflict}");
    assert_eq!(
        conflict["results"][0]["code"], "observation_or_operation_conflict",
        "{conflict}"
    );
    let after = project_tool(&state, &manager, TOOL, list, true).await;
    assert_eq!(after["sessions"].as_array().unwrap().len(), 3);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 7);
    state.shutdown().await;
}

// Exercise the saved lease, not just the Host observer. Keep the other two
// Workers running until the PM has actually received its first result.
#[actix_web::test]
async fn manager_resumes_for_the_first_worker_in_the_final_backoff_interval() {
    // The old 1s, 2s, 4s backoff would miss a completion between
    // seconds three and six. Leave time for storage on slower CI hosts.
    let deadline_ms = 6500_u64;
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let (requests, mut received) = mpsc::unbounded_channel();
    let provider = Arc::new(LocalProvider {
        requests,
        calls: AtomicUsize::new(0),
        max_requests: 15,
    });
    let mut ids = Vec::new();
    let state = web::Data::new(Box::pin(host(&root, provider.clone())).await);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let workspace = root.join("project");
    std::fs::create_dir(&workspace).unwrap();
    let project = state
        .project_store
        .create_with_project_path("Worker reuse", None, workspace.to_string_lossy(), vec![])
        .unwrap();
    let opened = owner_post!(
        app,
        &format!("/api/v1/projects/{}/manager", project.id),
        &json!({}),
        StatusCode::OK
    );
    use bamboo_orchestration::managed_session::project_worker::watch;
    let mut manager = state
        .storage
        .load_session(opened["session_id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    let mut active = Vec::new();
    for lane in ["red", "blue", "green"] {
        let create = json!({"action":"create_session","title":lane,"message":format!("Check {lane}."),"operation_id":uuid::Uuid::new_v4()});
        let first = project_tool(&state, &manager, TOOL, create, true).await;
        // This fixture invokes the Host service directly. Apply the same
        // enrollment that the runtime applies to an admitted tool result.
        assert!(watch::enroll(&mut manager, &first.to_string()).is_empty());
        let id = first["target_session_id"].as_str().unwrap().to_owned();
        ids.push(id);
        active.push(next(&mut received).await);
    }
    assert_eq!(watch::current(&manager).len(), 3);
    state.storage.save_session(&manager).await.unwrap();
    owner_post!(
        app,
        "/api/v1/chat",
        &json!({"session_id":manager.id,"message":"Wait for the first change to the three active Workers.", "model":native_work::MODEL}),
        StatusCode::ACCEPTED
    );
    let initial = next(&mut received).await;
    let intake = discover_project_tool(&mut received, initial, TOOL).await;
    assert!(intake.tools.iter().any(|s| s.function.name == TOOL));
    model_tool(
        intake,
        "read-workers",
        TOOL,
        json!({"action":"inspect_sessions","session_ids":ids}),
    );
    let inspected = next(&mut received).await;
    let rows = model_tool_result(&inspected, "read-workers");
    assert_eq!(rows["worker_agenda"]["wait_for_change"], json!([0, 1, 2]));
    let conditions: Vec<_> = rows["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["wait_condition"].clone())
        .collect();
    assert_eq!(conditions.len(), 3);
    let manager_turn = if inspected
        .tools
        .iter()
        .any(|s| s.function.name == "SubAgent")
    {
        inspected
    } else {
        model_tool(
            inspected,
            "discover-wait",
            "discover_capabilities",
            json!({"query":"SubAgent"}),
        );
        next(&mut received).await
    };
    model_tool(
        manager_turn,
        "wait-workers",
        "SubAgent",
        json!({"intent":"wait","until":{"deadline_ms":deadline_ms,"mode":"any","conditions":conditions}}),
    );
    let started = std::time::Instant::now();
    loop {
        let s = state
            .storage
            .load_session(&manager.id)
            .await
            .unwrap()
            .unwrap();
        let snap = bamboo_orchestration::status::snapshot(&s, chrono::Utc::now());

        if !snap["wait"].is_null() {
            let runtime = s.agent_runtime_state.as_ref().unwrap();
            assert!(runtime.waiting_for_bash.is_none());
            assert!(runtime.waiting_for_conditions.is_some());
            assert_eq!(snap["wait"]["reason"], "conditions");
            let response = test::call_service(
                &app,
                test::TestRequest::get()
                    .uri(&format!("/api/v1/sessions/{}/orchestration", manager.id))
                    .to_request(),
            )
            .await;
            assert!(response.status().is_success());
            let snapshot: Value = test::read_body_json(response).await;
            assert_eq!(
                snapshot["wait_routes"]["items"].as_array().map(Vec::len),
                Some(3),
                "{snapshot}"
            );
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "no waiting state"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    tokio::time::sleep(Duration::from_millis(3400).saturating_sub(started.elapsed())).await;
    active
        .pop()
        .unwrap()
        .reply
        .send(LLMChunk::Token("Green complete.".into()))
        .unwrap();
    settled(&state, &ids[2]).await;
    let resumed = next(&mut received).await;
    let s = state
        .storage
        .load_session(&manager.id)
        .await
        .unwrap()
        .unwrap();
    let receipt = s
        .messages
        .iter()
        .filter_map(|m| m.metadata.as_ref()?.get("condition_receipt"))
        .collect::<Vec<_>>();
    assert_eq!(receipt.len(), 1);
    let watches = watch::current(&s);
    assert_eq!(watches.len(), 3);
    assert!(
        watches[2].finished(&s),
        "the explicit receipt retires the same Worker input"
    );
    assert!(!watches[0].finished(&s) && !watches[1].finished(&s));
    let inspected = project_tool(
        &state,
        &manager,
        TOOL,
        json!({
            "action":"inspect_sessions","session_ids":ids
        }),
        true,
    )
    .await;
    assert_eq!(inspected["sessions"][0]["next_action"], "wait_for_change");
    assert_eq!(inspected["sessions"][2]["next_action"], "review_result");
    assert_eq!(receipt[0]["timed_out"], false);
    assert_eq!(receipt[0]["satisfied"], true);
    assert_eq!(
        receipt[0]["observations"],
        json!(["pending", "pending", "satisfied"])
    );
    resumed
        .reply
        .send(LLMChunk::Token("Review first result.".into()))
        .unwrap();
    for turn in active {
        turn.reply.send(LLMChunk::Token("Done.".into())).unwrap();
    }
    settled(&state, &manager.id).await;
    for id in &ids {
        settled(&state, id).await;
    }
    drop(app);
    state.shutdown().await;
}

#[actix_web::test]
async fn manager_collects_two_worker_outcomes_without_an_explicit_wait() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let new_provider = || {
        let (requests, received) = mpsc::unbounded_channel();
        let provider = Arc::new(LocalProvider {
            requests,
            calls: AtomicUsize::new(0),
            max_requests: 20,
        });
        (provider, received)
    };
    let (provider, mut received) = new_provider();
    let state = web::Data::new(Box::pin(host(&root, provider)).await);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let workspace = root.join("workers");
    std::fs::create_dir(&workspace).unwrap();
    let project = state
        .project_store
        .create_with_project_path("Parallel review", None, workspace.to_string_lossy(), vec![])
        .unwrap();
    let opened = owner_post!(
        app,
        &format!("/api/v1/projects/{}/manager", project.id),
        &json!({}),
        StatusCode::OK
    );
    let pm = opened["session_id"].as_str().unwrap();
    state
        .permission_checker
        .permission_config()
        .unwrap()
        .grant_scoped_session_permission(
            pm,
            PermissionType::ExecuteCommand,
            "project_manager_work create_session",
        );
    owner_post!(
        app,
        "/api/v1/chat",
        &json!({"session_id":pm,"message":"Delegate three independent checks. Review early results as they arrive.", "model":native_work::MODEL}),
        StatusCode::ACCEPTED
    );
    let mut current = next(&mut received).await;
    let mut workers = vec![];
    let mut ids = vec![];
    for lane in ["slow", "second", "first"] {
        current = discover_project_tool(&mut received, current, TOOL).await;
        model_tool(
            current,
            lane,
            TOOL,
            json!({
                "action":"create_session", "operation_id":uuid::Uuid::new_v4(),
                "title":lane,"message":format!("Check {lane} independently.")
            }),
        );
        let one = next(&mut received).await;
        let two = next(&mut received).await;
        let (manager, worker) = if capabilities(&one)["role"] == "worker" {
            (two, one)
        } else {
            (one, two)
        };
        assert_eq!(capabilities(&worker)["role"], "worker");
        assert_eq!(capabilities(&manager)["role"], "project_manager");
        let receipt = model_tool_result(&manager, lane);
        assert_eq!(receipt["admitted"], true);
        ids.push(receipt["target_session_id"].as_str().unwrap().to_owned());
        workers.push(worker);
        current = manager;
    }
    current
        .reply
        .send(LLMChunk::Token("All three checks have started.".into()))
        .unwrap();
    settled(&state, pm).await;
    for (id, reply) in [(2, "First outcome"), (1, "Second outcome")] {
        workers
            .pop()
            .unwrap()
            .reply
            .send(LLMChunk::Token(reply.into()))
            .unwrap();
        settled(&state, &ids[id]).await;
    }
    let manager = state.storage.load_session(pm).await.unwrap().unwrap();
    let report = project_tool(
        &state,
        &manager,
        TOOL,
        json!({"action":"inspect_sessions","session_ids":ids}),
        true,
    )
    .await;
    assert_eq!(report["worker_agenda"]["review_result"], json!([1, 2]));
    assert_eq!(report["worker_agenda"]["wait_for_change"], json!([0]));
    let snapshot: Value = test::call_and_read_body_json(
        &app,
        test::TestRequest::get()
            .uri(&format!("/api/v1/sessions/{pm}/orchestration"))
            .to_request(),
    )
    .await;
    let actions = snapshot["scoped_actions_v2"]["items"].as_array().unwrap();
    assert_eq!(actions.len(), 3);
    assert_eq!(
        actions
            .iter()
            .filter(|row| row["action"] == "review_result")
            .count(),
        2
    );
    assert_eq!(
        actions
            .iter()
            .filter(|row| row["action"] == "wait_for_change")
            .count(),
        1
    );
    assert!(actions
        .iter()
        .all(|row| row["reference"].is_string() && row["expires_at"].is_string()));
    eprintln!(
        "worker_agenda={} pm_idle_before_completion=true explicit_wait=false",
        report["worker_agenda"]
    );
    // Both outcomes must reach the Manager, whether they were batched at
    // the Inbox boundary or the second one arrived during the first wake.
    let mut delivered = std::collections::BTreeSet::new();
    for _ in 0..2 {
        let wake = tokio::time::timeout(Duration::from_secs(10), received.recv())
            .await
            .expect("automatic PM activation")
            .unwrap();
        assert_eq!(capabilities(&wake)["role"], "project_manager");
        for id in &ids[1..] {
            let notice = format!("Project Worker {id} changed.");
            let count = wake
                .messages
                .iter()
                .filter(|m| m.content.contains(&notice))
                .count();
            assert!(count <= 1, "duplicate notice for {id}");
            if count == 1 {
                delivered.insert(id);
            }
        }
        wake.reply
            .send(LLMChunk::Token("Reviewing the available outcomes.".into()))
            .unwrap();
        if delivered.len() == 2 {
            break;
        }
    }
    assert_eq!(delivered.len(), 2);
    settled(&state, pm).await;
    // Let the third result arrive during a real user gate. No automatic
    // resume may consume a human decision. Leave that outcome for restart.
    let mut paused = state.storage.load_session(pm).await.unwrap().unwrap();
    {
        use bamboo_orchestration::managed_session::project_worker::watch;
        // The two automatic results must stay retired even without the
        // transient Inbox cursor. The slow instruction is still outstanding.
        let mut rotated = paused.clone();
        *rotated.session_inbox_admission_mut() = Default::default();
        let tracked = watch::current(&rotated);
        assert_eq!(tracked.len(), 3);
        assert!(!tracked[0].finished(&rotated));
        assert!(tracked[1..].iter().all(|entry| entry.finished(&rotated)));
    }
    paused.set_pending_question(
        "scope".into(),
        "ask_user".into(),
        "Select a scope".into(),
        vec![],
        true,
    );
    paused.set_last_run_status("awaiting_response");
    state.storage.save_session(&paused).await.unwrap();
    workers
        .pop()
        .unwrap()
        .reply
        .send(LLMChunk::Token("Slow outcome.".into()))
        .unwrap();
    settled(&state, &ids[0]).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(850), received.recv())
            .await
            .is_err()
    );
    assert_eq!(state.session_inbox.inspect(pm).await.unwrap().pending, 0);
    state.shutdown().await;
    drop(app);
    // Simulate the user having resolved the question before the first
    // reconciliation on the replacement Host. The old event feed is gone.
    let mut resumed = state.storage.load_session(pm).await.unwrap().unwrap();
    assert!(resumed.has_pending_question());
    resumed.clear_pending_question();
    resumed.set_last_run_status("completed");
    state.storage.save_session(&resumed).await.unwrap();
    drop(state);
    // Attribute the first request to this Host and to the exact Manager.
    // Never drain unrelated requests until a matching role appears.
    let (provider, mut recovered) = new_provider();
    let restarted = web::Data::new(Box::pin(host(&root, provider)).await);
    let app = test::init_service(
        App::new()
            .app_data(restarted.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let reopened = owner_post!(
        app,
        &format!("/api/v1/projects/{}/manager", project.id),
        &json!({}),
        StatusCode::OK
    );
    assert_eq!(reopened["session_id"], pm);
    let route = format!("/api/v1/projects/{}/goals", project.id);
    let held = read_goals!(app, &route);
    assert_eq!(held["activity"]["paused"], true, "{held}");
    assert_eq!(held["activity"]["needs_resume"], true);
    assert_eq!(held["activity"]["scan_enabled"], false);
    assert!(
        tokio::time::timeout(Duration::from_millis(850), recovered.recv())
            .await
            .is_err()
    );
    assert_eq!(
        restarted.session_inbox.inspect(pm).await.unwrap().pending,
        0
    );
    let resumed = owner_post!(
        app,
        &format!("{route}/actions"),
        &json!({"action":"resume_activity", "expected_revision":held["revision"]}),
        StatusCode::OK
    );
    assert_eq!(resumed["activity"]["paused"], false, "{resumed}");
    let wake = tokio::time::timeout(Duration::from_secs(10), recovered.recv())
        .await
        .expect("recover the unobserved outcome after restart")
        .unwrap();
    assert!(
        received.is_empty(),
        "unexpected request from the previous Host"
    );
    let owner = format!("Current Session ID: {}", json!(pm));
    let is_manager = wake
        .messages
        .iter()
        .any(|m| m.content.lines().any(|line| line == owner));
    let facts = capabilities(&wake);
    let counts: Vec<_> = ids
        .iter()
        .map(|id| {
            let notice = format!("Project Worker {id} changed.");
            wake.messages
                .iter()
                .filter(|m| m.content.contains(&notice))
                .count()
        })
        .collect();
    let observation = format!(
        "owner={is_manager} role={} scope={} blocked={} notices={counts:?}",
        facts["role"], facts["scope"], facts["board"]["blocked"]
    );
    assert!(is_manager, "{observation}");
    assert_eq!(facts["role"], "project_manager", "{observation}");
    assert_eq!(facts["scope"], "this_project", "{observation}");
    assert_eq!(counts, [1, 1, 1], "{observation}");
    wake.reply
        .send(LLMChunk::Token("All three results reviewed.".into()))
        .unwrap();
    settled(&restarted, pm).await;
    assert_eq!(
        restarted.session_inbox.inspect(pm).await.unwrap().pending,
        0
    );
    restarted.shutdown().await;
}
