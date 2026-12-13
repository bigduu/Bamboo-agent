//! Hold one Child at its provider and prove that the Parent can use both
//! sibling results before that Child returns.
use super::*;

async fn next_turn(
    requests: &mut mpsc::UnboundedReceiver<native_work::ModelRequest>,
) -> native_work::ModelRequest {
    tokio::time::timeout(WAIT, requests.recv())
        .await
        .expect("Parent or Child model turn")
        .unwrap()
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

#[actix_web::test]
async fn parent_uses_two_child_results_while_third_is_still_running() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().canonicalize().unwrap();
    let (send, mut requests) = mpsc::unbounded_channel();
    let provider = Arc::new(LocalProvider {
        requests: send,
        calls: AtomicUsize::new(0),
        max_requests: 15,
    });
    let state = web::Data::new(
        Box::pin(native_work::host_with_limits(
            &path,
            provider.clone(),
            14,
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
    let mut parent = discover_project_tool(&mut requests, first, "SubAgent").await;
    let mut children = Vec::new();
    for lane in ["one", "two", "three"] {
        let launch = format!("launch-{lane}");
        model_tool(
            parent,
            &launch,
            "SubAgent",
            json!({"message":format!("Review lane {lane}.")}),
        );
        let a = next_turn(&mut requests).await;
        let b = next_turn(&mut requests).await;
        let (receipt, child) = if a
            .messages
            .iter()
            .any(|m| m.tool_call_id.as_deref() == Some(&launch))
        {
            (a, b)
        } else {
            (b, a)
        };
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
    model_tool(
        resumed,
        "apply-first",
        "Task",
        json!({"tasks":[{"id":"one","content":"Check the first result","status":"completed"}]}),
    );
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
    model_tool(
        second_turn,
        "wait-last",
        "SubAgent",
        json!({"intent":"wait","target":three}),
    );
    wait_for_suspension(&state, &root.id).await;
    last.reply
        .send(LLMChunk::Token("third-ready-165".into()))
        .unwrap();
    let done = next_turn(&mut requests).await;
    for token in ["first-ready-732", "second-ready-384", "third-ready-165"] {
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
