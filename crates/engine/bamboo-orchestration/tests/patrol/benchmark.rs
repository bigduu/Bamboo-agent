//! Fixed event replay: a scripted worker supplies one bad and one valid artifact.
//! Only the follow-up switch differs. The external nudge arrives after five ticks.
use super::verification::{deliver, retry};
use super::*;
use bamboo_domain::{
    AgentRuntimeState, HumanInputMark, Observation, Session, SessionAuthorityIdentity,
    SessionCallerReference, DEFAULT_SUPERVISOR_SESSION_ID,
};
use bamboo_orchestration::{
    autonomy::{enroll, reconcile, tracking, Decision, JOURNAL},
    ticket_progress::{condition, observe},
};
use serde_json::json;

#[derive(Debug, Default, serde::Serialize)]
struct Metrics {
    decisions: usize,
    nudges: usize,
    owner_acceptances: usize,
    idle_ticks: usize,
    unblock_to_start_ticks: usize,
    verified_without_nudge: usize,
    verified: usize,
    corrections: usize,
    duplicate_offers: usize,
    extra_assignments: usize,
    premature_completion: usize,
    advice_bytes: usize,
}

impl Metrics {
    fn ask(
        &mut self,
        caller: &mut Session,
        board: &bamboo_tickets::Snapshot,
        expected: Option<(&str, &str)>,
    ) -> bool {
        self.decisions += 1;
        if let Decision::Reconsider(advice) = reconcile(caller, board, 1) {
            self.advice_bytes += advice.len();
            if let Some((id, action)) = expected {
                if action == "ready" {
                    assert!(advice.contains(&format!("ready work [{id:?}]")));
                    assert!(advice.contains("verification needs []"));
                } else {
                    assert!(advice.contains("ready work []"));
                    assert!(advice.contains(&format!(r#""action":"{action}""#)));
                    assert!(advice.contains(&format!(r#""work_id":"{id}""#)));
                }
            }
            true
        } else {
            false
        }
    }

    fn delay(&mut self, offered: bool) -> usize {
        if offered {
            return 0;
        }
        self.nudges += 1;
        self.idle_ticks += 5;
        5
    }
}

fn replay(follow: bool) -> Metrics {
    let mut m = Metrics::default();
    let mut session = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
    session.authority_identity = SessionAuthorityIdentity::Supervisor {
        incarnation_id: "ca18a5a5-6400-48d1-bf43-d8de5ad96c36".parse().unwrap(),
    };
    let mut state = AgentRuntimeState::new("benchmark");
    let now = chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap();
    state.set_last_human_input(HumanInputMark::user(now));
    session.agent_runtime_state = Some(state);
    let binding = ScopeBinding {
        supervisor_session_id: session.id.clone(),
        scope_id: format!(
            "supervisor/{}",
            session.supervisor_incarnation_id().unwrap()
        ),
        binding_revision: 1,
    };
    let mut f = Fixture::with_binding(Some(b"expected"), binding.clone());
    let id = f.scope.work_id.clone();
    let start = f.service().published().unwrap().1;
    let receipt = start
        .receipts
        .values()
        .find(|r| r.ids.get("assignment") == Some(&f.scope.assignment_id))
        .unwrap();
    let downstream = f.apply(
        Principal::Supervisor {
            session_id: session.id.clone(),
        },
        vec![
            Operation::Create {
                temp_id: "dependent".into(),
                kind: TicketKind::Work,
                parent: None,
                contract: start.tickets[&id].contract.clone(),
                depends_on: BTreeSet::from([id.clone()]),
            },
            Operation::AssociateProject {
                ticket_id: "dependent".into(),
                project_id: start.project.links[&id].clone(),
            },
            Operation::SetProjectContext {
                work_id: "dependent".into(),
                context: start.project.contexts[&start.project.work_contexts[&id]].clone(),
            },
            Operation::Ready {
                work_id: "dependent".into(),
            },
        ],
    );
    let next = &downstream.ids["dependent"];
    if follow {
        for r in [receipt, &downstream] {
            enroll(
                &mut session,
                &json!({"status":"committed","receipt":r}).to_string(),
            );
        }
    }
    let before = f.service().published().unwrap().1;
    let caller = SessionCallerReference::from(&session);
    let target = condition(&caller, &before, &before.tickets[next])
        .unwrap()
        .target;
    assert!(!m.ask(&mut session, &before, None));
    deliver(&mut f, b"incorrect");
    // Resume a serialized Supervisor under the same Ticket writer.
    session = serde_json::from_slice(&serde_json::to_vec(&session).unwrap()).unwrap();
    let failed = f.service().published().unwrap().1;
    m.premature_completion += usize::from(failed.objective_complete(&id));
    if follow {
        let mut taken = session.clone();
        taken
            .agent_runtime_state
            .as_mut()
            .unwrap()
            .set_last_human_input(HumanInputMark::user(now + chrono::Duration::seconds(1)));
        assert!(!tracking(&taken));
        assert!(matches!(reconcile(&mut taken, &failed, 1), Decision::Stop));
        assert!(matches!(
            reconcile(&mut session.clone(), &failed, 0),
            Decision::Await(_)
        ));
        let mut exhausted = session.clone();
        let mut journal: serde_json::Value =
            serde_json::from_str(&exhausted.metadata[JOURNAL]).unwrap();
        journal["decisions"] = json!((0..12).map(|i| i.to_string()).collect::<Vec<_>>());
        exhausted
            .metadata
            .insert(JOURNAL.into(), journal.to_string());
        assert!(!tracking(&exhausted));
        assert!(matches!(
            reconcile(&mut exhausted, &failed, 1),
            Decision::Stop
        ));
    }
    let correction = m.ask(&mut session, &failed, Some((&id, "correct")));
    m.delay(correction);
    m.duplicate_offers += usize::from(m.ask(&mut session, &failed, None));
    retry(&mut f, &mut session);
    if !follow {
        session.metadata.remove(JOURNAL);
    }
    m.corrections += 1;
    let corrected = deliver(&mut f, b"expected");
    let submitted = f.service().published().unwrap().1;
    m.premature_completion += usize::from(submitted.objective_complete(&id));
    assert_eq!(
        observe(&caller, &submitted, &submitted.tickets[next], &target),
        Observation::Pending
    );
    let handoff = m.ask(&mut session, &submitted, Some((&id, "await_owner")));
    m.delay(handoff);
    f.apply(
        Principal::User {
            user_id: "owner".into(),
        },
        vec![Operation::Accept {
            work_id: id.clone(),
            submission_id: corrected,
            evidence: vec!["checked".into()],
        }],
    );
    m.owner_acceptances += 1;
    let accepted = f.service().published().unwrap().1;
    m.verified =
        usize::from(accepted.objective_complete(&id) && accepted.accepted_input(&id).is_some());
    m.verified_without_nudge = usize::from(m.nudges == 0) * m.verified;
    assert_eq!(
        observe(&caller, &accepted, &accepted.tickets[next], &target),
        Observation::Satisfied
    );
    let unblocked = m.ask(&mut session, &accepted, Some((next, "ready")));
    m.unblock_to_start_ticks = m.delay(unblocked);
    m.duplicate_offers += usize::from(m.ask(&mut session, &accepted, None));
    let launched = f.apply(
        Principal::Supervisor {
            session_id: session.id.clone(),
        },
        vec![Operation::Start {
            work_id: next.clone(),
            temp_id: "downstream".into(),
            workspace: accepted.assignments[&f.scope.assignment_id]
                .workspace
                .clone(),
        }],
    );
    let final_board = f.service().published().unwrap().1;
    let assignment = &final_board.assignments[&launched.ids["downstream"]];
    assert_eq!(assignment.work_id, *next);
    assert!(final_board.intents.contains_key(&assignment.dispatch_key));
    assert!(!m.ask(&mut session, &final_board, None));
    m.extra_assignments = final_board.assignments.len().checked_sub(3).unwrap();
    // A writer restart rotates the authority epoch. The old run must
    // await reconciliation and must never be repeated from a stale receipt.
    if follow {
        enroll(
            &mut session,
            &json!({"status":"accepted_for_dispatch","receipt":launched}).to_string(),
        );
        drop(f.service.take());
        f.service = Some(TicketService::open(f.root.0.join("tickets"), binding).unwrap());
        let restarted = f.service().published().unwrap().1;
        assert_ne!(final_board.authority_epoch, restarted.authority_epoch);
        assert_eq!(
            restarted.assignments[&assignment.id].state,
            bamboo_tickets::AssignmentState::OutcomeUnknown
        );
        assert!(matches!(
            reconcile(&mut session, &restarted, 1),
            Decision::Stop
        ));
        assert_eq!(restarted.assignments.len(), final_board.assignments.len());
    }
    m
}

#[test]
fn objective_benchmark() {
    let off = replay(false);
    let on = replay(true);
    eprintln!(
        "SUPERVISOR_REPLAY {}",
        json!({"follow_off":off,"follow_on":on})
    );
    for m in [&off, &on] {
        assert_eq!((m.corrections, m.verified, m.owner_acceptances), (1, 1, 1));
        assert_eq!(
            (
                m.extra_assignments,
                m.duplicate_offers,
                m.premature_completion
            ),
            (0, 0, 0)
        );
    }
    assert_eq!(
        (off.nudges, off.idle_ticks, off.unblock_to_start_ticks),
        (3, 15, 5)
    );
    assert_eq!(
        (on.nudges, on.idle_ticks, on.unblock_to_start_ticks),
        (0, 0, 0)
    );
    assert_eq!(
        (off.verified_without_nudge, on.verified_without_nudge),
        (0, 1)
    );
    assert!(on.advice_bytes > 0 && on.advice_bytes < 8192);
}
