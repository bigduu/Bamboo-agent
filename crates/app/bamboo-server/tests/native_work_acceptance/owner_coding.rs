//! A real isolated checkout, native tools, a local model gate and a fake forge.
use super::*;
use bamboo_tools::permission::PermissionType;

#[actix_web::test]
async fn owner_coding_run_uses_only_the_approved_checkout_and_submits_for_review() {
    Box::pin(exercise_coding(true, false)).await;
}

#[actix_web::test]
async fn failed_checks_keep_the_unpublished_revision_in_the_owner_handoff() {
    Box::pin(exercise_coding(false, false)).await;
}

#[actix_web::test]
async fn correction_requires_owner_consent_and_reports_mismatched_origin_to_manager() {
    Box::pin(exercise_coding(true, true)).await;
}

async fn exercise_coding(publish: bool, correction: bool) {
    let directory = managed_work_home();
    let root = directory.path().canonicalize().unwrap();
    let workspace = execution_workspace(&root);
    let (requests, mut worker) = mpsc::unbounded_channel();
    let state = web::Data::new(
        Box::pin(native_work::host_with_limits(
            &root,
            Arc::new(LocalProvider {
                requests,
                calls: AtomicUsize::new(0),
                max_requests: 8,
            }),
            8,
            1,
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
    let create = service
        .prepare_command(
            &owner,
            "coding-fixture",
            vec![
                Operation::Create {
                    temp_id: "feature".into(),
                    kind: TicketKind::Work,
                    parent: None,
                    depends_on: BTreeSet::new(),
                    contract: Contract {
                        title: "Change the fixture".into(),
                        objective: if publish {
                            "Edit fixture.txt, test, commit, open a fixture PR"
                        } else {
                            "Edit fixture.txt and test only. Report failures without publishing."
                        }
                        .into(),
                        constraints: vec!["Use only the local fixture".into()],
                        acceptance: vec!["The checked change is committed".into()],
                        allowed_tools: BTreeSet::from(["Task".into(), "Read".into()]),
                        user_acceptance_required: true,
                    },
                },
                Operation::AssociateProject {
                    ticket_id: "feature".into(),
                    project_id: project.id.clone(),
                },
                Operation::Ready {
                    work_id: "feature".into(),
                },
            ],
        )
        .unwrap();
    let id = service.work_update(&owner, &create).unwrap().ids["feature"].clone();
    let board = service.published().unwrap().1;
    let target = json!({"project_id":project.id,"scope_id":board.binding.scope_id,"work_id":id,"record_revision":board.tickets[&id].record_revision,"authority_epoch":board.authority_epoch});
    let uri = "/api/v1/tickets/project-run";
    let options = owner_post!(app, uri, &json!({"target":target}), StatusCode::OK);
    assert_eq!(options["coding_available"], true);
    let mut run = options["worktrees"][0].clone();
    run["operation_id"] = json!(uuid::Uuid::new_v4());
    run["project_revision"] = options["project_revision"].clone();
    if correction {
        run["correction"] = json!({"repository":"team/fixture","pull_request":42,"base":"dev"});
        owner_post!(
            app,
            uri,
            &json!({"target":target,"start":run}),
            StatusCode::FORBIDDEN
        );
        let mut invalid = run.clone();
        invalid["coding"] = json!("allow_host_commands");
        invalid["correction"]["repository"] = json!("https://untrusted.invalid/team/fixture");
        owner_post!(
            app,
            uri,
            &json!({"target":target,"start":invalid}),
            StatusCode::UNPROCESSABLE_ENTITY
        );
    }
    run["coding"] = json!("allow_host_commands");
    let mut wrong = run.clone();
    wrong["branch"] = json!("other");
    owner_post!(
        app,
        uri,
        &json!({"target":target,"start":wrong}),
        StatusCode::CONFLICT
    );
    assert!(service.published().unwrap().1.assignments.is_empty());
    let start = json!({"target":target,"start":run});
    let first = owner_post!(app, uri, &start, StatusCode::OK);
    let replay = owner_post!(app, uri, &start, StatusCode::OK);
    assert_eq!(first["assignment_id"], replay["assignment_id"]);
    macro_rules! receive {
        () => {
            tokio::time::timeout(WAIT, worker.recv())
                .await
                .expect("coding Worker must continue")
                .unwrap()
        };
    }
    let request = receive!();
    let board = service.published().unwrap().1;
    let assignment = &board.assignments[first["assignment_id"].as_str().unwrap()];
    let session = &assignment.runtime.as_ref().unwrap().session_id;
    assert_local_worker_tools(
        &request.tools,
        &["Task", "Read", "Edit", "exec_command", "write_stdin"],
    );
    assert_eq!(
        board.tickets[&id].contract.allowed_tools,
        BTreeSet::from(["Task".into(), "Read".into()])
    );
    model_tool(
        request,
        "peers",
        "session_message",
        json!({"action":"list_targets","scope":"current_user","limit":1}),
    );
    let request = receive!();
    assert!(
        request
            .messages
            .iter()
            .any(|m| m.tool_call_id.as_deref() == Some("peers")
                && m.tool_success == Some(true)
                && m.content.contains("targets")),
        "{:?}",
        request.messages.last()
    );
    let checkout = Path::new(&workspace.worktree);
    let file = checkout.join("fixture.txt");
    let permissions = state.permission_checker.permission_config().unwrap();
    permissions.grant_scoped_session_permission(
        session,
        PermissionType::WriteFile,
        file.to_str().unwrap(),
    );
    let check = if publish {
        "grep -qx updated fixture.txt && git -c core.hooksPath=/dev/null -c user.name=Fixture -c user.email=test@example.invalid -c commit.gpgsign=false commit -m verified -- fixture.txt && git rev-parse HEAD"
    } else {
        "grep -qx missing fixture.txt || { echo CHECK_FAILED; exit 1; }"
    };
    permissions.grant_scoped_session_permission(session, PermissionType::ExecuteCommand, check);
    // Only the forge response is simulated. Git must publish the tested commit
    // to a real disposable bare repository over the local file transport.
    let remote = root.join("review.git");
    native_work::git(&root, &["init", "--bare", remote.to_str().unwrap()]);
    native_work::git(
        checkout,
        &["remote", "add", "fixture", remote.to_str().unwrap()],
    );
    let forge = "git -c core.hooksPath=/dev/null -c protocol.allow=never -c protocol.file.allow=always push --quiet fixture HEAD:refs/heads/review && echo https://forge.invalid/fixture/pull/1";
    if publish {
        permissions.grant_scoped_session_permission(session, PermissionType::ExecuteCommand, forge);
    }
    model_tool(
        request,
        "outside",
        "Edit",
        json!({"file_path":Path::new(&workspace.repo).join("fixture.txt"),"old_string":"disposable native acceptance","new_string":"wrong"}),
    );
    let request = receive!();
    assert!(request
        .messages
        .iter()
        .any(|m| m.tool_call_id.as_deref() == Some("outside") && m.tool_success == Some(false)));
    model_tool(request, "read", "Read", json!({"file_path":file}));
    let request = receive!();
    assert!(request
        .messages
        .iter()
        .any(|m| m.tool_call_id.as_deref() == Some("read") && m.tool_success == Some(true)));
    model_tool(
        request,
        "edit",
        "Edit",
        json!({"file_path":file,"old_string":"disposable native acceptance","new_string":"updated"}),
    );
    let request = receive!();
    assert_eq!(
        std::fs::read_to_string(&file).unwrap(),
        "updated\n",
        "{:?}",
        request.messages.last()
    );
    let mut request = request;
    if !publish {
        for (name, args) in [
            (
                "wrong-directory",
                json!({"cmd":check,"workdir":workspace.repo}),
            ),
            ("detached-service", json!({"cmd":check,"service":true})),
        ] {
            model_tool(request, name, "exec_command", args);
            request = receive!();
            assert!(request
                .messages
                .iter()
                .any(|m| m.tool_call_id.as_deref() == Some(name)
                    && m.tool_success == Some(false)
                    && m.content.contains("assigned working directory")));
        }
    }
    model_tool(
        request,
        "test",
        "exec_command",
        json!({"cmd":check,"yield_time_ms":10000}),
    );
    let request = receive!();
    let head = native_work::git(checkout, &["rev-parse", "HEAD"]);
    assert_eq!(
        native_work::git(Path::new(&workspace.repo), &["rev-parse", "HEAD"]),
        workspace.base_commit
    );
    assert_eq!(
        std::fs::read_to_string(Path::new(&workspace.repo).join("fixture.txt")).unwrap(),
        "disposable native acceptance\n"
    );
    let (request, handoff) = if publish {
        assert_ne!(head, workspace.base_commit, "{:?}", request.messages.last());
        assert!(request
            .messages
            .iter()
            .any(|m| m.tool_call_id.as_deref() == Some("test") && m.content.contains(&head)));
        model_tool(
            request,
            "forge",
            "exec_command",
            json!({"cmd":forge,"yield_time_ms":10000}),
        );
        let request = receive!();
        assert!(request
            .messages
            .iter()
            .any(|m| m.content.contains("https://forge.invalid/fixture/pull/1")));
        assert_eq!(
            native_work::git(&remote, &["rev-parse", "refs/heads/review"]),
            head
        );
        let handoff = format!(
            "Verified fixture.txt using grep. Commit {head}. https://forge.invalid/fixture/pull/1"
        );
        (request, handoff)
    } else {
        assert_eq!(head, workspace.base_commit);
        assert!(
            request
                .messages
                .iter()
                .any(|m| m.tool_call_id.as_deref() == Some("test")
                    && m.content.contains("CHECK_FAILED")),
            "{:?}",
            request.messages.last()
        );
        assert!(native_work::git(&remote, &["for-each-ref", "refs/heads"]).is_empty());
        (request, format!("grep failed on {head} with uncommitted edits to fixture.txt. No publication authorized."))
    };
    request
        .reply
        .send(LLMChunk::Token(handoff.clone()))
        .unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            let board = service.published().unwrap().1;
            let card = &board.tickets[&id];
            if card.state == WorkState::Submitted && card.active_assignment.is_none() {
                assert!(card.accepted_submission.is_none());
                assert_eq!(board.assignments.len(), 1);
                let submission = &board.submissions[card.current_submission.as_ref().unwrap()];
                let artifact = &submission.artifacts[0];
                assert_eq!(artifact.sha256, content_hash(handoff.as_bytes()));
                assert_eq!(
                    service.read_artifact(&owner, artifact, 4096).unwrap(),
                    handoff.as_bytes()
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    if correction {
        let opened = owner_post!(
            app,
            &format!("/api/v1/projects/{}/manager", project.id),
            &json!({}),
            StatusCode::OK
        );
        let manager = state
            .storage
            .expect_session(opened["session_id"].as_str().unwrap())
            .await;
        let detail = project_tool(
            &state,
            &manager,
            "project_manager_work",
            json!({"action":"inspect","work_id":id}),
            true,
        )
        .await;
        let attempt = &detail["execution"]["history"][0];
        assert_eq!(attempt["assignment_id"], first["assignment_id"]);
        assert_eq!(attempt["session_id"], *session);
        assert_eq!(attempt["accepted"], false);
        let report = &attempt["correction"];
        assert_eq!(report["target"], run["correction"], "{attempt}");
        assert_eq!(report["blocker"], "revision_changed", "{report}");
        assert_eq!(report["attempts_used"], 0);
        assert_eq!(report["next_action"], "verify_checkout_and_pr_revision");
    }
    // The first run is settled, so the workspace and capacity are available.
    // A different, otherwise eligible card cannot inherit the consumed grant.
    let next = super::super::project_scan::create_work(
        &service,
        &owner,
        &project.id,
        "Another card",
        true,
        Some("fixture.txt"),
        &[],
    );
    let mut redirected = target.clone();
    redirected["work_id"] = json!(next);
    redirected["record_revision"] =
        json!(service.published().unwrap().1.tickets[&next].record_revision);
    let next_options = owner_post!(app, uri, &json!({"target":redirected}), StatusCode::OK);
    assert_eq!(next_options["coding_available"], true);
    let mut redirected_run = next_options["worktrees"][0].clone();
    redirected_run["operation_id"] = run["operation_id"].clone();
    redirected_run["project_revision"] = next_options["project_revision"].clone();
    redirected_run["coding"] = run["coding"].clone();
    owner_post!(
        app,
        uri,
        &json!({"target":redirected,"start":redirected_run}),
        StatusCode::CONFLICT
    );
    assert_eq!(service.published().unwrap().1.assignments.len(), 1);
    assert!(worker.try_recv().is_err());
    state.shutdown().await;
}
