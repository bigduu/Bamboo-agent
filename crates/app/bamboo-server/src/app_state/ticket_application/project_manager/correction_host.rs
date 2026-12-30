//! Exercise the actual Worker loop and Ticket ledger. Only GitHub and the
//! model are local fixtures. The Git branch and its successor are real.
use super::*;
use actix_web::{http::StatusCode, test, App};
use bamboo_llm::LLMChunk;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::mpsc;

#[macro_use]
#[allow(dead_code)]
#[path = "../../../../tests/common/native_work.rs"]
mod native_work;
use native_work::{git, LocalProvider, WAIT};

#[actix_web::test]
async fn a_single_worker_corrects_and_verifies_the_new_commit() {
    Box::pin(exercise(Status::VerifiedAtHead)).await;
}

#[actix_web::test]
async fn exhausted_last_turn_does_not_leave_a_waiting_worker() {
    Box::pin(exercise(Status::BudgetExhausted)).await;
}

#[actix_web::test]
async fn pausing_a_project_prevents_the_automatic_check_and_correction() {
    Box::pin(exercise(Status::ProjectPaused)).await;
}

async fn exercise(expected: Status) {
    let home = tempfile::Builder::new()
        .prefix(".bamboo-managed-test-")
        .tempdir_in(std::env::home_dir().unwrap())
        .unwrap();
    let root = home.path().canonicalize().unwrap();
    let workspace = native_work::execution_workspace(&root);
    let checkout = Path::new(&workspace.worktree);
    git(
        checkout,
        &["remote", "add", "origin", "https://github.com/team/app.git"],
    );
    let (requests, mut calls) = mpsc::unbounded_channel();
    let limits = if expected == Status::BudgetExhausted {
        2
    } else {
        4
    };
    let state = web::Data::new(
        Box::pin(native_work::host_with_limits(
            &root,
            Arc::new(LocalProvider {
                requests,
                calls: AtomicUsize::new(0),
                max_requests: 2,
            }),
            limits,
            1,
        ))
        .await,
    );
    let probes = Arc::new(AtomicUsize::new(0));
    let count = probes.clone();
    let initial = workspace.base_commit.clone();
    assert!(state
        .tickets
        .project_work_host()
        .unwrap()
        .correction_forge
        .set(Arc::new(move |plan, branch| {
            let head = plan.head.as_deref().unwrap();
            let first = count.fetch_add(1, Ordering::SeqCst) == 0;
            assert_eq!(first, head == initial);
            let mut reply = if first {
                tests::forge(head, "FAILURE", None)
            } else {
                tests::forge(head, "SUCCESS", Some("APPROVED"))
            };
            reply["data"]["repository"]["pr"]["headRefName"] = json!(branch);
            reply
        }))
        .is_ok());
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::configure_routes),
    )
    .await;
    let project = state
        .project_store
        .create_with_project_path(
            "Correction",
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
            "correction-fixture",
            vec![
                Operation::Create {
                    temp_id: "one".into(),
                    kind: TicketKind::Work,
                    parent: None,
                    depends_on: BTreeSet::new(),
                    contract: Contract {
                        title: "Review change".into(),
                        objective: "Correct a local change".into(),
                        constraints: vec!["Local only".into()],
                        acceptance: vec!["Pass the check".into()],
                        user_acceptance_required: true,
                        allowed_tools: BTreeSet::from(["Task".into(), "Read".into()]),
                    },
                },
                Operation::AssociateProject {
                    ticket_id: "one".into(),
                    project_id: project.id.clone(),
                },
                Operation::Ready {
                    work_id: "one".into(),
                },
            ],
        )
        .unwrap();
    let id = service.work_update(&owner, &create).unwrap().ids["one"].clone();
    let board = service.published().unwrap().1;
    let target = json!({"project_id":project.id,"scope_id":board.binding.scope_id,"work_id":id,
        "record_revision":board.tickets[&id].record_revision,"authority_epoch":board.authority_epoch});
    let uri = "/api/v1/tickets/project-run";
    let options = owner_post!(app, uri, &json!({"target":target}), StatusCode::OK);
    let mut run = options["worktrees"][0].clone();
    run["operation_id"] = json!(uuid::Uuid::new_v4());
    run["project_revision"] = options["project_revision"].clone();
    run["coding"] = json!("allow_host_commands");
    run["correction"] = json!({"repository":"team/app","pull_request":42,"base":"dev"});
    let started = owner_post!(
        app,
        uri,
        &json!({"target":target,"start":run}),
        StatusCode::OK
    );
    let key = started["assignment_id"].as_str().unwrap();
    let first = tokio::time::timeout(WAIT, calls.recv())
        .await
        .unwrap()
        .unwrap();
    let admitted = service.published().unwrap().1.assignments[key]
        .runtime
        .clone()
        .unwrap();
    if expected == Status::ProjectPaused {
        state
            .tickets
            .pause_project_activity(&state.project_store.get(&project.id).unwrap())
            .await
            .unwrap();
    }
    first
        .reply
        .send(LLMChunk::Token("Ready to review.".into()))
        .unwrap();
    if expected != Status::ProjectPaused {
        let next = tokio::time::timeout(WAIT, calls.recv())
            .await
            .expect("expected one correction")
            .unwrap();
        assert_eq!(
            next.messages
                .iter()
                .filter(|m| m.content.contains("CI failed")
                    && m.content.contains(&workspace.base_commit))
                .count(),
            1
        );
        assert!(next
            .messages
            .iter()
            .all(|m| !m.content.contains("INJECTED")));
        if expected == Status::VerifiedAtHead {
            git(
                checkout,
                &[
                    "-c",
                    "user.name=Fixture",
                    "-c",
                    "user.email=test@example.invalid",
                    "commit",
                    "--allow-empty",
                    "-m",
                    "corrected",
                ],
            );
        }
        next.reply
            .send(LLMChunk::Token("Owner review required.".into()))
            .unwrap();
    }
    let board = tokio::time::timeout(WAIT, async {
        loop {
            let board = service.published().unwrap().1;
            if board.tickets[&id].state == WorkState::Submitted {
                break board;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(board.assignments.len(), 1);
    let assignment = &board.assignments[key];
    assert_eq!(assignment.runtime.as_ref(), Some(&admitted));
    assert!(board.tickets[&id].accepted_submission.is_none());
    let session = state
        .storage
        .load_session(&admitted.session_id)
        .await
        .unwrap()
        .unwrap();
    let report = inspect(&board, assignment, &session).unwrap();
    assert_eq!(report["status"], json!(expected), "{report}");
    assert_eq!(report["next_action"], expected.next_action());
    assert_eq!(
        probes.load(Ordering::SeqCst),
        match expected {
            Status::ProjectPaused => 0,
            Status::BudgetExhausted => 1,
            _ => 2,
        }
    );
    if expected == Status::VerifiedAtHead {
        assert_eq!(report["head"], git(checkout, &["rev-parse", "HEAD"]));
        assert!(report["blocker"].is_null());
    } else {
        assert_eq!(report["blocker"], json!(expected));
    }
    assert!(calls.try_recv().is_err());
    state.shutdown().await;
}
