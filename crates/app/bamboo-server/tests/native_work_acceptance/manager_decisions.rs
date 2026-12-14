//! Real Ticket service, typed tool execution and a local model.
use super::*;
use bamboo_domain::{ConditionWait, Observation};
use bamboo_engine::session_app::child_completion_coordinator::HostConditions;

// Keep the concrete Actix service local to each test, including the
// TempDir guard for its isolated ledger and Git worktree.
macro_rules! manager_host {
    ($budget:expr) => {{
        let directory = managed_work_home();
        let root = directory.path().canonicalize().unwrap();
        let workspace = execution_workspace(&root);
        let (requests, worker) = mpsc::unbounded_channel();
        let state = web::Data::new(
            Box::pin(host(
                &root,
                Arc::new(LocalProvider {
                    requests,
                    calls: AtomicUsize::new(0),
                    max_requests: $budget,
                }),
            ))
            .await,
        );
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(bamboo_server::configure_routes),
        )
        .await;
        let project = state
            .project_store
            .create_with_project_path(
                "Native",
                None,
                workspace.repo.clone(),
                vec![WorkspaceBinding {
                    path: workspace.worktree.clone(),
                    label: None,
                    git_common_dir: None,
                }],
            )
            .unwrap();
        let (service, owner) = state
            .tickets
            .authority(Principal::User {
                user_id: "host-owner".into(),
            })
            .await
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
        (
            directory, root, workspace, state, app, worker, project, manager, service, owner,
        )
    }};
}

#[actix_web::test]
async fn manager_start_rechecks_blockers_and_the_selected_version() {
    let (_directory, _root, workspace, state, app, mut worker, project, manager, service, owner) =
        manager_host!(3);
    let tool = "project_manager_work";
    let id = crate::project_scan::create_work(
        &service,
        &owner,
        &project.id,
        "Initial task",
        false,
        None,
        &[],
    );
    let mut start = json!({"action":"start","work_id":id,"operation_id":uuid::Uuid::new_v4(),"worktree":workspace.worktree});
    let brief = bamboo_tickets::DraftBrief {
        source_session_id: "fixture".into(),
        facts: Vec::new(),
        decisions: Vec::new(),
        open_questions: vec!["Which platform should this target?".to_string()],
        required_files: BTreeSet::new(),
        sources: vec![bamboo_tickets::DraftSource {
            message_id: "source".into(),
            content_sha256: content_hash(b"question"),
        }],
    };
    let command = service
        .prepare_command(
            &owner,
            &uuid::Uuid::new_v4().to_string(),
            vec![
                Operation::SetDraftBrief {
                    work_id: id.clone(),
                    brief,
                },
                Operation::Ready {
                    work_id: id.clone(),
                },
            ],
        )
        .unwrap();
    service.work_update(&owner, &command).unwrap();

    let inspect = json!({"action":"inspect","work_id":id});
    let before = service.published().unwrap().1;
    let detail = project_tool(&state, &manager, tool, inspect.clone(), true).await;
    assert_eq!(
        detail["capabilities"]["dispatch_blocker"]["kind"],
        "open_questions"
    );
    project_tool(&state, &manager, tool, start.clone(), false).await;
    start["expected_record_revision"] = json!(before.tickets[&id].record_revision);
    let denied = project_tool(&state, &manager, tool, start.clone(), false).await;
    assert!(denied["error"]
        .as_str()
        .unwrap()
        .contains("dispatch_blocked"));
    assert_eq!(service.published().unwrap().1.seq, before.seq);
    let watch: ConditionWait = serde_json::from_value(json!({
        "conditions":[detail["wait_condition"]], "mode":"any", "deadline_ms":30000
    }))
    .unwrap();
    let mut obs = [Observation::Unavailable];
    state
        .tickets
        .observe(&manager, &watch, &mut obs, &mut Default::default())
        .await;
    assert_eq!(obs, [Observation::Pending]);
    let mut observed = manager.clone();
    observed.metadata.insert(
        bamboo_orchestration::conditions::LAST_WAIT.into(),
        json!({"request":watch,"observations":["pending"],"observed_at":chrono::Utc::now(),
            "timed_out":true,"satisfied":false})
        .to_string(),
    );
    state.storage.save_session(&observed).await.unwrap();
    let get_progress = || {
        test::TestRequest::get()
            .uri(&format!("/api/v1/sessions/{}/orchestration", manager.id))
            .to_request()
    };
    let pending: Value = test::call_and_read_body_json(&app, get_progress()).await;
    let link = &pending["scoped_actions_v2"]["items"][0];
    assert_eq!(link["target_id"], id);
    assert_eq!(link["revision"], before.tickets[&id].record_revision);
    assert!(link["reference"].is_string());
    let clarify = Operation::ResolveDraftQuestions {
        work_id: id.clone(),
        expected_record_revision: before.tickets[&id].record_revision,
        resolution: "Use macOS.".into(),
    };
    let supervisor = Authority::from_verified_host(
        before.binding.clone(),
        Principal::Supervisor {
            session_id: before.binding.supervisor_session_id.clone(),
        },
    );
    let attempted = service
        .prepare_command(
            &supervisor,
            &uuid::Uuid::new_v4().to_string(),
            vec![clarify.clone()],
        )
        .unwrap();
    assert!(service.work_update(&supervisor, &attempted).is_err());
    let command = service
        .prepare_command(&owner, &uuid::Uuid::new_v4().to_string(), vec![clarify])
        .unwrap();
    service.work_update(&owner, &command).unwrap();
    state
        .tickets
        .observe(&manager, &watch, &mut obs, &mut Default::default())
        .await;
    assert_eq!(obs, [Observation::Satisfied]);
    let resolved: Value = test::call_and_read_body_json(&app, get_progress()).await;
    let current = &resolved["scoped_actions_v2"]["items"][0];
    assert_eq!(current["target_id"], id);
    assert_ne!(current["reference"], link["reference"]);
    assert_ne!(current["revision"], link["revision"]);
    let preview = project_tool(
        &state,
        &manager,
        tool,
        json!({"action":"list_sessions"}),
        true,
    )
    .await;
    let selected = &preview["assignments"][0];
    assert_eq!(selected["ticket_id"], id);
    start["expected_record_revision"] = selected["record_revision"].clone();
    let mut contract = before.tickets[&id].contract.clone();
    contract.objective = "Review a different deployment plan.".into();
    let changed = service
        .prepare_command(
            &owner,
            &uuid::Uuid::new_v4().to_string(),
            vec![Operation::UpdateContract {
                work_id: id.clone(),
                contract,
            }],
        )
        .unwrap();
    service.work_update(&owner, &changed).unwrap();
    state
        .tickets
        .observe(&manager, &watch, &mut obs, &mut Default::default())
        .await;
    assert_eq!(obs, [Observation::RevisionChanged]);
    let latest = service.published().unwrap().1;
    project_tool(&state, &manager, tool, start.clone(), false).await;
    assert_eq!(service.published().unwrap().1.seq, latest.seq);
    assert!(latest.assignments.is_empty());
    assert!(worker.try_recv().is_err());
    let refreshed = project_tool(&state, &manager, tool, inspect, true).await;
    start["expected_record_revision"] = refreshed["ticket"]["record_revision"].clone();
    let first = project_tool(&state, &manager, tool, start.clone(), true).await;
    let replay = project_tool(&state, &manager, tool, start, true).await;
    assert!(first["receipt"]["ids"]["assignment"].is_string());
    assert_eq!(
        first["receipt"]["ids"]["assignment"],
        replay["receipt"]["ids"]["assignment"]
    );
    assert_eq!(service.published().unwrap().1.assignments.len(), 1);
    let turn = tokio::time::timeout(WAIT, worker.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(turn
        .messages
        .iter()
        .any(|m| m.content.contains("Use macOS.")));
    drop(turn);
    drop(app);
    state.shutdown().await;
}

#[actix_web::test]
async fn manager_reads_scoped_outcomes_and_live_gates() {
    let (_directory, root, _workspace, state, app, mut worker, project, manager, service, owner) =
        manager_host!(6);
    let tool = "project_manager_work";
    let id = crate::project_scan::create_work(
        &service,
        &owner,
        &project.id,
        "Initial task",
        true,
        None,
        &[],
    );
    let apply = |ops| {
        let cmd = service
            .prepare_command(&owner, &uuid::Uuid::new_v4().to_string(), ops)
            .unwrap();
        service.work_update(&owner, &cmd).unwrap()
    };
    let mut choices = Vec::new();
    for (key, approve) in [("alpha", true), ("beta", false)] {
        let action = bamboo_tickets::Action {
            kind: "review".into(),
            target: key.into(),
            data_hash: content_hash(key.as_bytes()),
            amount: None,
            permissions: BTreeSet::new(),
            risk: "test-only".into(),
        };
        let fingerprint = content_hash(&canonical_bytes(&action).unwrap());
        let request_id = apply(vec![Operation::Ask {
            work_id: id.clone(),
            temp_id: key.into(),
            prompt: format!("Allow {key}?"),
            action: Some(action),
        }])
        .ids[key]
            .clone();
        choices.push((request_id, fingerprint, approve));
    }
    let inspect = json!({"action":"inspect","work_id":id});
    let open = project_tool(&state, &manager, tool, inspect.clone(), true).await;
    let conditions: Vec<_> = open["pending_input"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["wait_condition"].clone())
        .collect();
    assert_eq!(conditions.len(), 2);
    let wait: ConditionWait =
        serde_json::from_value(json!({"conditions":conditions,"mode":"all","deadline_ms":30000}))
            .unwrap();
    let mut obs = vec![Observation::Unavailable; 2];
    state
        .tickets
        .observe(&manager, &wait, &mut obs, &mut Default::default())
        .await;

    assert_eq!(obs, [Observation::Pending; 2]);
    for (request_id, fingerprint, approve) in choices.clone() {
        apply(vec![Operation::DecideApproval {
            request_id,
            prompt_revision: 1,
            fingerprint,
            approve,
        }]);
    }

    state
        .tickets
        .observe(&manager, &wait, &mut obs, &mut Default::default())
        .await;

    assert_eq!(obs, [Observation::Satisfied; 2]);
    let other =
        crate::project_scan::create_work(&service, &owner, &project.id, "Other", true, None, &[]);
    for (rid, _, approved) in &choices {
        let read = |work: &str| json!({"action":"inspect","work_id":work,"request_id":rid});
        let view = project_tool(&state, &manager, tool, read(&id), true).await;
        assert_eq!(
            view["decision"]["status"],
            if *approved { "approved" } else { "denied" }
        );
        assert!(
            view["decision"].get("answer").is_none()
                && view["decision"].get("fingerprint").is_none()
        );
        project_tool(&state, &manager, tool, read(&other), false).await;
    }
    let foreign_root = root.join("foreign");
    std::fs::create_dir(&foreign_root).unwrap();
    let foreign = state
        .project_store
        .create_with_project_path("Foreign", None, foreign_root.to_string_lossy(), vec![])
        .unwrap();
    let opened = owner_post!(
        app,
        &format!("/api/v1/projects/{}/manager", foreign.id),
        &json!({}),
        StatusCode::OK
    );
    let outsider = state
        .storage
        .load_session(opened["session_id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    let lookup = json!({"action":"inspect","work_id":id,"request_id":choices[0].0});
    project_tool(&state, &outsider, tool, lookup.clone(), false).await;
    let mut foreign_obs = [Observation::Unavailable; 2];
    state
        .tickets
        .observe(&outsider, &wait, &mut foreign_obs, &mut Default::default())
        .await;
    assert_eq!(foreign_obs, [Observation::Unavailable; 2]);

    let mut contract = service.published().unwrap().1.tickets[&id].contract.clone();
    contract.objective = "A revised objective.".into();
    apply(vec![Operation::UpdateContract {
        work_id: id.clone(),
        contract,
    }]);
    let stale = project_tool(&state, &manager, tool, lookup, true).await;
    assert_eq!(
        stale["decision"],
        json!({"request_id":choices[0].0,"status":"stale"})
    );
    state
        .tickets
        .observe(&manager, &wait, &mut obs, &mut Default::default())
        .await;
    assert_eq!(obs, [Observation::RevisionChanged; 2]);
    state.config.write().await.features.ticket_mutation = false;
    owner_post!(
        app,
        "/api/v1/chat",
        &json!({"session_id":manager.id,"message":"Inspect the project board.", "model":native_work::MODEL}),
        StatusCode::ACCEPTED
    );
    let initial = tokio::time::timeout(WAIT, worker.recv())
        .await
        .unwrap()
        .unwrap();
    let intake = discover_project_tool(&mut worker, initial, tool).await;

    for action in ["manage", "replan", "start"] {
        assert_eq!(
            capabilities(&intake)["actions"][action]["blocked"],
            "ticket_mutation_disabled"
        );
    }
    assert_eq!(capabilities(&intake)["actions"]["list"], "callable");
    let check = invoke_project_tool(&state, &manager, tool, inspect).await;
    if let Ok(ToolOutcome::Completed(result)) = check {
        let value: Value = serde_json::from_str(&result.result).unwrap();
        assert_eq!(
            value["capabilities"]["actions"][1]["blocker"],
            "mutation_disabled"
        );
    } else {
        panic!("missing ticket inspection");
    }
    intake
        .reply
        .send(LLMChunk::Token("Reviewed.".into()))
        .unwrap();
    drop(app);
    state.shutdown().await;
}
