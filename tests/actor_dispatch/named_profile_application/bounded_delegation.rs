//! Real CLI, catalog, admission, provider projections and nested completion.
//! The scripted model never supplies a profile binding or native ceiling.
use super::*;

struct Delegation {
    workspace: PathBuf,
    shadow: PathBuf,
    profile: PathBuf,
    coordinator: Mutex<Option<String>>,
    reviewer: Mutex<Option<String>>,
    root_turn: AtomicUsize,
    member_turn: AtomicUsize,
    read: AtomicBool,
}

async fn reply(body: web::Json<Value>, state: web::Data<Delegation>) -> HttpResponse {
    let text = body["messages"].to_string();
    let finish = |message: &str| (json!({"content":message}), "stop");
    let create = |id: &str| {
        handoff_call(
            id,
            "SubAgent",
            json!({
                "intent":"chat","role":"reviewer","message":"Inspect the supplied file and report its contents."
            }),
        )
    };
    let wait = |id: &str, target: &Value| {
        handoff_call(id, "SubAgent", json!({"intent":"wait","target":target}))
    };
    let (delta, reason) = if body["tools"]
        .as_array()
        .is_none_or(|tools| tools.is_empty())
    {
        finish("auxiliary")
    } else if body["model"] == "native-root" && declared_tools(&body).contains("SubAgent") {
        match state.root_turn.fetch_add(1, Ordering::SeqCst) {
            0 => handoff_call(
                "coordinator",
                "SubAgent",
                json!({
                    "intent":"chat","role":"coordinator","message":"Delegate one authorized inspection to the reviewer. Report the result."
                }),
            ),
            1 => {
                let id = handoff_result(&body, "coordinator")["actor_id"].clone();
                *state.coordinator.lock().unwrap() = id.as_str().map(str::to_owned);
                wait("wait-coordinator", &id)
            }
            _ if text.contains("coordinator-confirmed-841") => finish("Root finished"),
            _ => finish("Root did not receive the coordinator result"),
        }
    } else if body["model"] == "native-child" {
        match state.member_turn.fetch_add(1, Ordering::SeqCst) {
            0 => {
                let schema = body["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|s| s["function"]["name"] == "SubAgent")
                    .expect("bounded SubAgent");
                let properties = &schema["function"]["parameters"]["properties"];
                assert_eq!(properties["intent"]["enum"], json!(["chat", "wait"]));
                assert_eq!(properties["role"]["enum"], json!(["reviewer"]));
                assert!(text.contains("bounded_delegation") && text.contains("restricted_child"));
                create("shadowed")
            }
            1 => {
                // The same-named local file must block rather than replace the built-in.
                let rejected = handoff_tool(&body, "shadowed");
                assert!(
                    rejected.contains("named_delegation_unavailable"),
                    "unexpected response to a shadowed profile: {rejected}"
                );
                std::fs::remove_file(&state.shadow).unwrap();
                create("review")
            }
            2 => {
                let result = handoff_result(&body, "review");
                let id = result["actor_id"].clone();
                assert!(id.is_string(), "missing reviewer in {result}");
                *state.reviewer.lock().unwrap() = id.as_str().map(str::to_owned);
                // A revoked profile must not strand an existing Child. The
                // wait uses ownership, a fresh launch rechecks the catalog.
                std::fs::remove_file(&state.profile).unwrap();
                wait("wait-review", &id)
            }
            3 if text.contains("review-complete-841") => create("revoked"),
            4 => {
                let denied = handoff_tool(&body, "revoked");
                assert!(
                    denied.contains("named_delegation_unavailable"),
                    "a revoked coordinator must not launch more work: {denied}"
                );
                finish("coordinator-confirmed-841")
            }
            _ => finish("Missing nested result"),
        }
    } else if body["model"] == "inspection" {
        let tools = declared_tools(&body);
        assert!(tools.contains("Read"));
        for denied in [
            "Write",
            "Edit",
            "exec_command",
            "write_stdin",
            "SubAgent",
            "session_control",
            "team_board",
        ] {
            assert!(!tools.contains(denied), "unexpected {denied}");
        }
        assert!(text.contains("session_message.send"));
        if !state.read.swap(true, Ordering::SeqCst) {
            handoff_call(
                "inspect-file",
                "Read",
                json!({"file_path": state.workspace.join("input.txt")}),
            )
        } else {
            assert!(handoff_tool(&body, "inspect-file").contains("ACTUAL_READ_EVIDENCE"));
            finish("review-complete-841")
        }
    } else {
        finish("auxiliary")
    };
    let event = json!({"id":"delegation","object":"chat.completion.chunk","choices":[{"index":0,"delta":delta,"finish_reason":reason}]});
    HttpResponse::Ok()
        .content_type("text/event-stream")
        .body(format!("data: {event}\n\ndata: [DONE]\n\n"))
}

#[actix_web::test]
async fn project_opt_in_reaches_a_real_local_reviewer_and_waits() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let data = root.join("host");
    let workspace = root.join("workspace");
    std::fs::create_dir_all(&data).unwrap();
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::write(workspace.join("input.txt"), "ACTUAL_READ_EVIDENCE").unwrap();
    let projects = bamboo_projects::ProjectStore::open(&data).unwrap();
    let project = projects
        .create_with_project_path("bounded", None, workspace.to_string_lossy(), vec![])
        .unwrap();
    let local = projects.paths().project_home(&project.id).join("agents");
    std::fs::create_dir_all(&local).unwrap();
    std::fs::write(
        local.join("coordinator.md"),
        definition(
            "coordinator",
            "Coordinate a bounded inspection.",
            "native-child",
        )
        .replace("tools:", "delegate_to_builtin: reviewer\ntools:")
        .replace("[Read, Glob, Write]", "[Read]"),
    )
    .unwrap();
    let shadow = local.join("reviewer.md");
    std::fs::write(
        &shadow,
        definition("reviewer", "Not the built-in.", "inspection"),
    )
    .unwrap();
    let state = web::Data::new(Delegation {
        workspace: workspace.clone(),
        shadow,
        profile: local.join("coordinator.md"),
        coordinator: Mutex::default(),
        reviewer: Mutex::default(),
        root_turn: AtomicUsize::new(0),
        member_turn: AtomicUsize::new(0),
        read: AtomicBool::new(false),
    });
    let probe = state.clone();
    let server = HttpServer::new(move || App::new().app_data(probe.clone())
        .route("/v1/chat/completions",web::post().to(reply))
        .route("/v1/models",web::get().to(||async {HttpResponse::Ok().json(json!({"data":[{"id":"native-root"},{"id":"native-child"},{"id":"inspection"}]}))})))
        .workers(1).bind(("127.0.0.1",0)).unwrap();
    let url = format!("http://{}/v1", server.addrs()[0]);
    let server = server.run();
    let handle = server.handle();
    actix_web::rt::spawn(server);
    let config = json!({
        "provider":"openai","features":{"provider_model_ref":true},
        "providers":{"openai":{"api_key":"fixture-key","base_url":url,"model":"native-root",
            "runtime_models":["native-root","native-child","inspection"]}},
        "defaults":{"chat":{"provider":"openai","model":"native-root"},
            "subagent_models":{"reviewer":{"provider":"openai","model":"inspection"}}},
        "subagents":{"runtime":"actor","executor":"bamboo_runtime","max_concurrent":2,"max_spawn_depth":2}
    });
    std::fs::write(
        data.join("config.json"),
        serde_json::to_vec(&config).unwrap(),
    )
    .unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap();
    let (mut host, base) = start_ready_host(&data, &client).await;
    client.post(format!("{base}/chat")).json(&json!({
        "session_id":"native-root","message":"Use the coordinator and authorize a nested reviewer.",
        "model":"native-root","provider":"openai","model_ref":{"provider":"openai","model":"native-root"},
        "permission_mode":"bypass","workspace_path":workspace,"project_id":project.id
    })).send().await.unwrap().error_for_status().unwrap();
    let store = SessionStoreV2::for_test(data).await;
    // The Host creates both children after this observer may have loaded its
    // catalog. Poll only the admitted Root, then refresh before child lookups.
    let parent = tokio::time::timeout(Duration::from_secs(45), async {
        loop {
            assert!(host.0.try_wait().unwrap().is_none());
            let root = store.expect_session("native-root").await;
            if matches!(
                root.last_run_status().as_deref(),
                Some("completed" | "error")
            ) {
                break root;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("bounded delegation did not finish");
    assert_eq!(parent.last_run_status().as_deref(), Some("completed"));
    assert!(
        parent.messages.iter().any(|m| m.content == "Root finished"),
        "coordinator result missing at Root. Calls to Root {}, coordinator {}, reviewer read {}",
        state.root_turn.load(Ordering::SeqCst),
        state.member_turn.load(Ordering::SeqCst),
        state.read.load(Ordering::SeqCst)
    );
    store.refresh_session_list_snapshot().await.unwrap();
    let id = state.coordinator.lock().unwrap().clone().unwrap();
    let coordinator = store.expect_session(&id).await;
    assert_eq!(
        coordinator.parent_session_id.as_deref(),
        Some("native-root")
    );
    assert_eq!(coordinator.last_run_status().as_deref(), Some("completed"));
    assert!(coordinator
        .messages
        .iter()
        .any(|m| m.content == "coordinator-confirmed-841"));
    let id = state.reviewer.lock().unwrap().clone().unwrap();
    let reviewer = store.expect_session(&id).await;
    assert_eq!(reviewer.last_run_status().as_deref(), Some("completed"));
    // A terminal notice can race a failed wait. Verify the tool receipts
    // independently of the completion text returned by the provider.
    for (owner, call, succeeded) in [
        (&parent, "coordinator", true),
        (&parent, "wait-coordinator", true),
        (&coordinator, "shadowed", false),
        (&coordinator, "review", true),
        (&coordinator, "wait-review", true),
        (&coordinator, "revoked", false),
        (&reviewer, "inspect-file", true),
    ] {
        let outcomes: Vec<_> = owner
            .messages
            .iter()
            .filter(|m| m.tool_call_id.as_deref() == Some(call))
            .map(|m| m.tool_success)
            .collect();
        assert_eq!(outcomes, vec![Some(succeeded)], "{call}");
    }
    assert_eq!(reviewer.spawn_depth, 2);
    assert_eq!(
        store
            .list_index_entries()
            .await
            .iter()
            .filter(|e| e.parent_session_id.as_deref() == Some(coordinator.id.as_str()))
            .count(),
        1,
        "a shadowed or revoked inspection must not create an extra Child"
    );
    assert_eq!(reviewer.parent_session_id.as_ref(), Some(&coordinator.id));
    assert_eq!(reviewer.workspace, coordinator.workspace);
    let binding: Value =
        serde_json::from_str(&reviewer.metadata["child.named_profile.v1"]).unwrap();
    assert_eq!(binding["source"], "builtin");
    assert_eq!(binding["tools"], json!(["Read"]));
    assert!(binding.get("delegate_to_builtin").is_none());
    drop(host);
    handle.stop(false).await;
}
