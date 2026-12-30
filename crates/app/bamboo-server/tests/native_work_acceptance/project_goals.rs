//! Owner REST grant → real Manager model request → normal Project Start →
//! independent Worker. Both model routes terminate on local test servers.
use super::project_scan::{create_work, host_for_scan, stream_body, worker_response};
use super::*;
use actix_web::{dev::ServerHandle, HttpResponse, HttpServer};
use bamboo_domain::{SessionKind, TaskPriority};
use bamboo_tickets::{Snapshot, TicketService};
use tokio::sync::oneshot;
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, Request,
};

const OBJECTIVE: &str = "Deliver an installation checklist";
const ACCEPTANCE: &str = "The owner accepts the selected checklist";

type Question = (Value, oneshot::Sender<Value>);

// Stop at a physical HTTP send so an owner edit really races the model,
// without hoping a sleep falls inside a provider's processing window.
fn manager_gate() -> (String, ServerHandle, mpsc::UnboundedReceiver<Question>) {
    let (send, requests) = mpsc::unbounded_channel::<Question>();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = HttpServer::new(move || {
        let send = send.clone();
        App::new().route(
            "/chat/completions",
            web::post().to(move |body: web::Json<Value>| {
                let send = send.clone();
                async move {
                    let (reply, answer) = oneshot::channel();
                    if send.send((body.into_inner(), reply)).is_err() {
                        return HttpResponse::ServiceUnavailable().finish();
                    }
                    let Ok(Ok(value)) = tokio::time::timeout(WAIT, answer).await else {
                        return HttpResponse::ServiceUnavailable().finish();
                    };
                    HttpResponse::Ok()
                        .content_type("text/event-stream")
                        .body(stream_body(json!({"content": value.to_string()}), "stop"))
                }
            }),
        )
    })
    .disable_signals()
    .workers(1)
    .listen(listener)
    .unwrap()
    .run();
    let handle = server.handle();
    actix_web::rt::spawn(server);
    (endpoint, handle, requests)
}

macro_rules! read_goal {
    ($app:ident, $route:ident) => {{
        let response = test::call_service(
            &$app,
            test::TestRequest::get()
                .uri(&$route)
                .peer_addr("127.0.0.1:5700".parse().unwrap())
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        test::read_body_json::<Value, _>(response).await
    }};
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Case {
    Manage,
    Observe,
    OutsideSelection,
    OwnerEdited,
    PrematureCompletion,
    OwnerConfirmation,
    Reopened,
}

impl Case {
    fn accepted_before_start(self) -> bool {
        matches!(self, Self::OwnerConfirmation | Self::Reopened)
    }

    fn mode(self) -> &'static str {
        if self == Self::Observe || self.accepted_before_start() {
            "observe"
        } else {
            "manage"
        }
    }

    fn answer(self, board: &Snapshot, selected: &str, sibling: &str) -> Value {
        let mut reply = json!({
            "action":"advance", "progress":"Preparing the checklist",
            "next_reason":"Check the submission and acceptance", "next_minutes":15,
            "steps":[{"text":"Draft installation checks", "status":"doing"}],
        });
        if self == Self::PrematureCompletion || self.accepted_before_start() {
            reply["action"] = json!("complete");
            reply["progress"] = json!("The checklist has been accepted");
            reply["steps"][0]["status"] = json!("done");
        } else {
            let id = if self == Self::OutsideSelection {
                sibling
            } else {
                selected
            };
            reply["work_id"] = json!(id);
            reply["record_revision"] = json!(board.tickets[id].record_revision);
        }
        reply
    }

    fn processed(self, view: &Value) -> bool {
        let goal = &view["goal"];
        match self {
            Self::Manage => view["reports"]
                .as_array()
                .is_some_and(|reports| reports.first().is_some_and(|r| r["kind"] == "dispatched")),
            Self::Observe | Self::OutsideSelection => {
                goal["status"] == "blocked" && goal["reason"] == "permission"
            }
            Self::OwnerEdited => goal["status"] == "active" && goal["reason"] == "stale",
            Self::PrematureCompletion => goal["status"] == "blocked" && goal["reason"] == "source",
            Self::OwnerConfirmation | Self::Reopened => goal["status"] == "review",
        }
    }
}

async fn settled_submission(service: &TicketService, selected: &str) -> Snapshot {
    tokio::time::timeout(WAIT, async {
        loop {
            let board = service.published().unwrap().1;
            let outcome = board.outcome(selected).unwrap();
            if outcome.evidence.is_some() && outcome.attempt.is_some_and(|a| a.process_stopped) {
                break board;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("Worker submitted its evidence and Host confirmed the process stopped")
}

async fn exercise(case: Case) {
    let home = managed_work_home();
    let root = home.path().canonicalize().unwrap();
    let workspace = execution_workspace(&root);
    let (endpoint, server, mut requests) = manager_gate();
    let workers = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(|request: &Request| worker_response(&request.body_json::<Value>().unwrap()))
        .mount(&workers)
        .await;
    let state =
        web::Data::new(Box::pin(host_for_scan(&root, &endpoint, Some(&workers.uri()))).await);
    let project = state
        .project_store
        .create_with_project_path(
            "Installation",
            None,
            workspace.repo,
            vec![WorkspaceBinding {
                path: workspace.worktree.clone(),
                label: None,
                git_common_dir: None,
            }],
        )
        .unwrap();
    let outside = state
        .project_store
        .create("Separate project", None)
        .unwrap();
    let (service, owner) = state
        .tickets
        .authority(Principal::User {
            user_id: "host-owner".into(),
        })
        .await
        .unwrap();
    let card = |project: &bamboo_domain::ProjectId, title: &str| {
        create_work(&service, &owner, project, title, true, None, &[])
    };
    // The oldest Ready work is on this Project but outside the user's selection.
    let sibling = card(&project.id, "Private sibling");
    let selected = card(&project.id, "Private checklist");
    let foreign = card(&outside.id, "Private outside");
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let acceptance = |submission: &str| {
        service
            .prepare_command(
                &owner,
                "accept-goal-work",
                vec![Operation::Accept {
                    work_id: selected.clone(),
                    submission_id: submission.into(),
                    evidence: vec!["Owner reviewed this exact checklist.".into()],
                }],
            )
            .unwrap()
    };
    // Exercise a first check on genuinely accepted Work. This also proves
    // owner confirmation isn't satisfied by an unrelated Ready sibling.
    if case.accepted_before_start() {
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
        let revision = service.published().unwrap().1.tickets[&selected].record_revision;
        super::managed_root::project_tool(
            &state,
            &manager,
            "project_manager_work",
            json!({"action":"start","work_id":selected,"expected_record_revision":revision,
                   "operation_id":uuid::Uuid::new_v4(),"worktree":workspace.worktree}),
            true,
        )
        .await;
        let board = settled_submission(&service, &selected).await;
        let submitted = board.tickets[&selected]
            .current_submission
            .as_deref()
            .unwrap();
        owner_post!(
            app,
            "/api/v1/tickets/update",
            &acceptance(submitted),
            StatusCode::OK
        );
    }
    let initial = service.published().unwrap().1;
    let revision = initial.tickets[&selected].record_revision;
    let route = format!("/api/v1/projects/{}/goals", project.id);
    let actions = format!("{route}/actions");
    let empty = read_goal!(app, route);
    assert!(empty["goal"].is_null());
    assert_eq!(empty["activity"]["scan_enabled"], false);
    let start = |ticket: &str| {
        json!({
            "expected_revision":empty["revision"], "action":"start", "mode":case.mode(),
            "objective":OBJECTIVE, "acceptance":ACCEPTANCE, "ticket_ids":[ticket], "language":"en",
        })
    };
    if case == Case::OutsideSelection {
        owner_post!(app, &actions, &start(&foreign), StatusCode::BAD_REQUEST);
        assert_eq!(read_goal!(app, route), empty);
    }
    let started = owner_post!(app, &actions, &start(&selected), StatusCode::OK);
    assert_eq!(started["goal"]["status"], "active");
    let Ok(Some((request, reply))) = tokio::time::timeout(WAIT, requests.recv()).await else {
        panic!(
            "{case:?} did not send the Manager check: {}",
            read_goal!(app, route)
        );
    };
    let system = request["messages"][0]["content"].as_str().unwrap();
    assert!(system.contains("Project Manager") && system.contains("next_minutes"));
    assert!(request["tools"].as_array().is_none_or(Vec::is_empty));
    let context: Value =
        serde_json::from_str(request["messages"][1]["content"].as_str().unwrap()).unwrap();
    assert_eq!(context["objective"], OBJECTIVE);
    assert_eq!(context["acceptance"], ACCEPTANCE);
    assert_eq!(context["mode"], case.mode());
    let tickets = context["evidence"]["tickets"].as_array().unwrap();
    assert_eq!(tickets.len(), 1);
    assert_eq!(tickets[0]["work_id"], selected);
    assert_eq!(tickets[0]["record_revision"], revision);
    assert_eq!(
        tickets[0]["state"],
        if case.accepted_before_start() {
            "accepted"
        } else {
            "ready"
        }
    );
    assert_eq!(
        context["evidence"]["accepted"],
        case.accepted_before_start()
    );
    if case.mode() == "manage" {
        assert_eq!(tickets[0]["candidate"], true);
    }
    let visible = context.to_string();
    for private in [&foreign, &sibling, &workspace.worktree] {
        assert!(!visible.contains(private));
    }
    assert!(!visible.contains("Private") && !visible.contains("drag-and-drop disk image"));
    assert_eq!(
        service.published().unwrap().1.assignments.len(),
        usize::from(case.accepted_before_start())
    );

    if case == Case::OwnerEdited {
        let edit = service
            .prepare_command(
                &owner,
                "change-priority",
                vec![Operation::SetPlanningMetadata {
                    ticket_id: selected.clone(),
                    expected_record_revision: revision,
                    priority: TaskPriority::High,
                    expected_completion_at: None,
                }],
            )
            .unwrap();
        owner_post!(app, "/api/v1/tickets/update", &edit, StatusCode::OK);
    }
    let before_reply = service.published().unwrap().1;
    assert_eq!(
        before_reply.tickets[&selected].state,
        initial.tickets[&selected].state
    );
    if case == Case::OwnerEdited {
        assert_ne!(before_reply.tickets[&selected].record_revision, revision);
    }
    reply
        .send(case.answer(&initial, &selected, &sibling))
        .unwrap();

    // For denials as well as successes wait for the durable decision, not
    // merely an empty queue while the model reply is still in transit.
    let processed = tokio::time::timeout(WAIT, async {
        loop {
            let current = read_goal!(app, route);
            if case.processed(&current) {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await;
    let Ok(view) = processed else {
        panic!(
            "{case:?} did not reach the expected decision: {}",
            read_goal!(app, route)
        );
    };
    assert_ne!(view["goal"]["status"], "completed");
    if matches!(case, Case::Manage | Case::OwnerEdited) {
        let instant = |key: &str| {
            chrono::DateTime::parse_from_rfc3339(view["goal"][key].as_str().unwrap()).unwrap()
        };
        assert!(instant("next_check_at") > instant("last_check_at"));
    }
    if case == Case::Manage {
        assert_eq!(view["reports"][0]["goal_id"], started["goal"]["id"]);
        assert!(view["reports"][0]["text"]
            .as_str()
            .unwrap()
            .contains(&selected));
        assert_eq!(view["goal"]["steps"][0]["status"], "doing");
        let board = settled_submission(&service, &selected).await;
        assert_eq!(board.assignments.len(), 1);
        assert_eq!(board.submissions.len(), 1);
        assert_eq!(board.tickets[&sibling].state, WorkState::Ready);
        assert_eq!(board.tickets[&foreign].state, WorkState::Ready);
        let outcome = board.outcome(&selected).unwrap();
        assert_eq!(outcome.work.state, WorkState::Submitted);
        assert!(!outcome.accepted);
        let attempt = outcome.attempt.unwrap();
        assert_eq!(
            attempt.workspace.as_ref().unwrap().worktree,
            workspace.worktree
        );
        let receipt = attempt.runtime.as_ref().unwrap();
        let worker = state
            .storage
            .load_session(&receipt.session_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(worker.kind, SessionKind::Root);
        assert_eq!(
            worker.project_id_meta().as_deref(),
            Some(project.id.as_str())
        );
        let submission = outcome.evidence.unwrap();
        assert_eq!(&submission.runtime, receipt);
        assert!(!submission.artifacts.is_empty() && !submission.evidence.is_empty());
        owner_post!(
            app,
            "/api/v1/tickets/update",
            &acceptance(&submission.id),
            StatusCode::OK
        );
        assert!(
            service
                .published()
                .unwrap()
                .1
                .outcome(&selected)
                .unwrap()
                .accepted
        );
    } else if case.accepted_before_start() {
        assert_eq!(view["reports"][0]["kind"], "review");
        assert_eq!(view["goal"]["evidence"]["accepted_count"], 1);
        let mut confirm = json!({"action":"complete","id":view["goal"]["id"],"expected_revision":view["revision"]});
        if case == Case::Reopened {
            let reopen = service
                .prepare_command(
                    &owner,
                    "reopen-before-confirming",
                    vec![Operation::Reopen {
                        work_id: selected.clone(),
                    }],
                )
                .unwrap();
            owner_post!(app, "/api/v1/tickets/update", &reopen, StatusCode::OK);
            owner_post!(app, &actions, &confirm, StatusCode::CONFLICT);
            let changed = read_goal!(app, route);
            assert_eq!(changed["goal"]["status"], "blocked");
            assert_eq!(changed["goal"]["reason"], "stale");
            assert_ne!(changed["revision"], confirm["expected_revision"]);
            confirm["expected_revision"] = changed["revision"].clone();
            owner_post!(app, &actions, &confirm, StatusCode::CONFLICT);
            assert!(
                !service
                    .published()
                    .unwrap()
                    .1
                    .outcome(&selected)
                    .unwrap()
                    .accepted
            );
        } else {
            let done = owner_post!(app, &actions, &confirm, StatusCode::OK);
            assert_eq!(done["goal"]["status"], "completed");
            assert_eq!(done["reports"][0]["kind"], "completed");
            assert!(
                service
                    .published()
                    .unwrap()
                    .1
                    .outcome(&selected)
                    .unwrap()
                    .accepted
            );
        }
        assert_eq!(service.published().unwrap().1.assignments.len(), 1);
    } else {
        let after = service.published().unwrap().1;
        assert!(after.assignments.is_empty() && after.submissions.is_empty());
        assert_eq!(
            canonical_bytes(&after.tickets).unwrap(),
            canonical_bytes(&before_reply.tickets).unwrap()
        );
        assert!(view["reports"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["kind"] != "dispatched"));
    }
    drop(app);
    state.shutdown().await;
    server.stop(false).await;
    assert!(requests.try_recv().is_err(), "a single goal decision");
    // Count actual Worker turns, not every HTTP request to the provider
    // (which can also receive model discovery traffic).
    let sent = workers.received_requests().await.unwrap();
    let requests = sent
        .iter()
        .map(|r| (r.method.as_str(), r.url.path()))
        .collect::<Vec<_>>();
    let turns = sent
        .iter()
        .filter(|r| r.method.as_str() == "POST" && r.url.path() == "/chat/completions")
        .map(|r| r.body_json::<Value>().unwrap())
        .collect::<Vec<_>>();
    if case == Case::Manage || case.accepted_before_start() {
        assert_eq!(turns.len(), 2, "{requests:?}");
        for body in &turns {
            let tools = body["tools"].as_array().expect("Worker tools");
            // This HTTP provider defers the peer tool. The Worker only calls
            // Task, so neither turn should have loaded another native tool.
            assert_eq!(
                tools
                    .iter()
                    .map(|tool| tool["function"]["name"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                ["Task", "discover_capabilities"]
            );
        }
        assert!(turns[1]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["role"] == "tool"
                && m["tool_call_id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("fixture-worker-task-"))));
    } else {
        assert!(sent.is_empty(), "{requests:?}");
    }
}

#[actix_web::test]
async fn manage_dispatches_only_the_selected_ready_work_for_owner_acceptance() {
    Box::pin(exercise(Case::Manage)).await;
}

#[actix_web::test]
async fn observe_rejects_a_model_start() {
    Box::pin(exercise(Case::Observe)).await;
}

#[actix_web::test]
async fn foreign_goal_and_unselected_ready_work_are_rejected() {
    Box::pin(exercise(Case::OutsideSelection)).await;
}

#[actix_web::test]
async fn owner_edit_during_model_request_invalidates_the_ready_revision() {
    Box::pin(exercise(Case::OwnerEdited)).await;
}

#[actix_web::test]
async fn a_completion_claim_cannot_replace_current_acceptance() {
    Box::pin(exercise(Case::PrematureCompletion)).await;
}

#[actix_web::test]
async fn accepted_work_still_requires_owner_confirmation_of_the_goal() {
    Box::pin(exercise(Case::OwnerConfirmation)).await;
}

#[actix_web::test]
async fn reopening_the_ticket_invalidates_the_goal_review_and_its_confirmation() {
    Box::pin(exercise(Case::Reopened)).await;
}
