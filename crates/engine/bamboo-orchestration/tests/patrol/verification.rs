use super::*;
use bamboo_domain::{
    AgentRuntimeState, HumanInputMark, Session, SessionAuthorityIdentity,
    DEFAULT_SUPERVISOR_SESSION_ID,
};
use bamboo_orchestration::{
    autonomy::{enroll, reconcile, Decision},
    ticket_progress::review,
    verification::{assess, Action},
    world::{project, WorldRequest},
};
use bamboo_tickets::{Effect, EffectState, Snapshot};

pub(super) fn deliver(fixture: &mut Fixture, content: &[u8]) -> String {
    let assignment_id = fixture.scope.assignment_id.clone();
    let artifact = fixture
        .service()
        .store_artifact(&fixture.runtime(), content)
        .unwrap();
    let result = fixture.apply(
        Principal::Worker {
            assignment_id: assignment_id.clone(),
            generation: fixture.scope.generation,
            run_id: fixture.receipt.run_id.clone(),
            session_id: fixture.receipt.session_id.clone(),
        },
        vec![Operation::Submit {
            assignment_id: assignment_id.clone(),
            temp_id: "submitted".into(),
            artifacts: vec![artifact],
            evidence: vec!["worker says all checks passed".into()],
        }],
    );
    let board = fixture.service().published().unwrap().1;
    assert_eq!(
        assess(&board, &board.tickets[&fixture.scope.work_id])
            .unwrap()
            .action,
        Action::Await
    );
    fixture.apply(
        Principal::Runtime,
        vec![Operation::RuntimeStopped {
            assignment_id,
            receipt: fixture.receipt.clone(),
            completed: true,
        }],
    );
    result.ids["submitted"].clone()
}

fn uncertain(board: &mut Snapshot, id: &str) {
    board.assignments.get_mut(id).unwrap().effects.insert(
        "effect".into(),
        Effect {
            action_fingerprint: "fingerprint".into(),
            state: EffectState::OutcomeUnknown,
            provider_receipt: None,
            artifact: None,
            file_intent: None,
        },
    );
}

#[test]
fn worker_claims_require_independent_evidence_and_stale_inputs_cannot_be_reviewed() {
    let mut fixture = Fixture::new();
    let submission = deliver(&mut fixture, b"claim");
    let board = fixture.service().published().unwrap().1;
    let id = &fixture.scope.work_id;
    let check = assess(&board, &board.tickets[id]).unwrap();
    assert_eq!(
        (check.action, check.reason),
        (Action::Verify, "no_content_check")
    );
    assert!(check.user_acceptance_required);
    assert_eq!(
        review(&board, &board.tickets[id]).unwrap()["assessment"]["action"],
        "verify"
    );
    for case in ["generation", "contract", "inputs", "stale"] {
        let mut stale = board.clone();
        let row = stale.submissions.get_mut(&submission).unwrap();
        match case {
            "generation" => row.generation += 1,
            "contract" => row.contract_revision += 1,
            "inputs" => {
                stale
                    .tickets
                    .get_mut(id)
                    .unwrap()
                    .depends_on
                    .insert("missing".into());
            }
            _ => row.stale = true,
        }
        let check = assess(&stale, &stale.tickets[id]).unwrap();
        assert_eq!(check.action, Action::Reconcile);
        assert_eq!(check.submission_id, None);
        assert!(review(&stale, &stale.tickets[id]).is_none());
    }
    let mut unresolved = board;
    uncertain(&mut unresolved, &fixture.scope.assignment_id);
    let check = assess(&unresolved, &unresolved.tickets[id]).unwrap();
    assert_eq!(
        (check.action, check.reason),
        (Action::Reconcile, "unknown_effect")
    );
}

#[test]
fn controller_reconsiders_only_exact_corrections_then_hands_off_owner_acceptance() {
    let mut session = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
    session.authority_identity = SessionAuthorityIdentity::Supervisor {
        incarnation_id: "ca18a5a5-6400-48d1-bf43-d8de5ad96c36".parse().unwrap(),
    };
    let mut runtime = AgentRuntimeState::new("verification");
    runtime.set_last_human_input(HumanInputMark::user(chrono::Utc::now()));
    session.agent_runtime_state = Some(runtime);
    let binding = ScopeBinding {
        supervisor_session_id: session.id.clone(),
        scope_id: format!(
            "supervisor/{}",
            session.supervisor_incarnation_id().unwrap()
        ),
        binding_revision: 1,
    };
    let mut fixture = Fixture::with_binding(Some(b"expected"), binding);
    let id = fixture.scope.work_id.clone();
    let failed = deliver(&mut fixture, b"incorrect");
    let board = fixture.service().published().unwrap().1;
    let receipt = board
        .receipts
        .values()
        .find(|r| r.ids.get("assignment") == Some(&fixture.scope.assignment_id))
        .unwrap();
    enroll(
        &mut session,
        &serde_json::json!({"status":"committed","receipt":receipt}).to_string(),
    );
    let page = project("head", &board, &WorldRequest::default()).unwrap();
    let gap = page.data.rows[0].verification.as_ref().unwrap();
    assert_eq!(gap.action, Action::Correct);
    assert!(page.data.rows[0].opportunity.is_none());
    assert_eq!(gap.submission_id.as_ref(), Some(&failed));
    assert!(page.data.rows[0].evidence.is_none());
    let mut stale = board.clone();
    stale.tickets.get_mut(&id).unwrap().expected_artifact_sha256 = None;
    assert!(matches!(
        reconcile(&mut session.clone(), &stale, 1),
        Decision::Stop
    ));
    let mut unknown = board.clone();
    uncertain(&mut unknown, &fixture.scope.assignment_id);
    assert!(
        matches!(reconcile(&mut session.clone(),&unknown,1),Decision::Reconsider(text) if text.contains("unknown_effect") && text.contains("\"action\":\"reconcile\""))
    );
    assert!(matches!(
        reconcile(&mut session.clone(), &board, 0),
        Decision::Await(_)
    ));
    assert!(
        matches!(reconcile(&mut session,&board,1),Decision::Reconsider(text) if text.contains(&failed) && text.contains("verification_failed") && !text.contains("worker says"))
    );
    assert!(matches!(reconcile(&mut session, &board, 1), Decision::Stop));

    retry(&mut fixture, &mut session);
    let corrected = deliver(&mut fixture, b"expected");
    let board = fixture.service().published().unwrap().1;
    let check = assess(&board, &board.tickets[&id]).unwrap();
    assert_eq!(check.generation, 2);
    assert_eq!(check.action, Action::AwaitOwner);
    assert!(!board.objective_complete(&id));
    assert!(
        matches!(reconcile(&mut session,&board,1),Decision::Reconsider(text) if text.contains(&corrected) && text.contains("await_owner") && !text.contains(&failed))
    );
    fixture.apply(
        Principal::User {
            user_id: "owner".into(),
        },
        vec![Operation::Accept {
            work_id: id.clone(),
            submission_id: corrected,
            evidence: vec!["independently checked".into()],
        }],
    );
    let board = fixture.service().published().unwrap().1;
    assert_eq!(
        assess(&board, &board.tickets[&id]).unwrap().action,
        Action::Complete
    );
    assert!(matches!(reconcile(&mut session, &board, 1), Decision::Stop));
}

pub(super) fn retry(fixture: &mut Fixture, session: &mut Session) {
    let board = fixture.service().published().unwrap().1;
    let id = fixture.scope.work_id.clone();
    let retry = fixture.apply(
        Principal::Supervisor {
            session_id: session.id.clone(),
        },
        vec![Operation::Start {
            work_id: id.clone(),
            temp_id: "next".into(),
            workspace: board.assignments[&fixture.scope.assignment_id]
                .workspace
                .clone(),
        }],
    );
    enroll(
        session,
        &serde_json::json!({"status":"accepted_for_dispatch","receipt":retry}).to_string(),
    );
    let assignment_id = retry.ids["next"].clone();
    let board = fixture.service().published().unwrap().1;
    let assignment = &board.assignments[&assignment_id];
    let intent = &board.intents[&assignment.dispatch_key];
    fixture.scope.assignment_id = assignment_id.clone();
    fixture.scope.generation = assignment.generation;
    fixture.receipt = RuntimeReceipt {
        dispatch_key: intent.dispatch_key.clone(),
        spec_hash: intent.spec_hash.clone(),
        run_id: "second-run".into(),
        session_id: "second-session".into(),
    };
    fixture.apply(
        Principal::Runtime,
        vec![
            Operation::Admitted {
                assignment_id: assignment_id.clone(),
                receipt: fixture.receipt.clone(),
            },
            Operation::Running { assignment_id },
        ],
    );
}
