use super::{contract, TestRoot};
use bamboo_domain::{
    AgentRuntimeState, HumanInputMark, Session, SessionAuthorityIdentity,
    DEFAULT_SUPERVISOR_SESSION_ID,
};
use bamboo_orchestration::autonomy::{enroll, reconcile, Decision};
use bamboo_tickets::*;
use serde_json::json;

struct Scenario {
    caller: Session,
    service: TicketService,
    owner: Authority,
    runtime: Authority,
    work: String,
    sibling: String,
    _root: TestRoot,
}

impl Scenario {
    fn new() -> Self {
        let root = TestRoot::new();
        let mut caller = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
        caller.authority_identity = SessionAuthorityIdentity::Supervisor {
            incarnation_id: "ca18a5a5-6400-48d1-bf43-d8de5ad96c36".parse().unwrap(),
        };
        let mut runtime = AgentRuntimeState::new("test");
        runtime.set_last_human_input(HumanInputMark::user(chrono::Utc::now()));
        caller.agent_runtime_state = Some(runtime);
        let binding = ScopeBinding {
            supervisor_session_id: caller.id.clone(),
            scope_id: format!("supervisor/{}", caller.supervisor_incarnation_id().unwrap()),
            binding_revision: 1,
        };
        let service = TicketService::open(&root.0, binding.clone()).unwrap();
        let owner = Authority::from_verified_host(
            binding.clone(),
            Principal::Supervisor {
                session_id: caller.id.clone(),
            },
        );
        let runtime = Authority::from_verified_host(binding, Principal::Runtime);
        let mut operations = Vec::new();
        for name in ["target", "sibling"] {
            operations.push(Operation::Create {
                temp_id: name.into(),
                kind: TicketKind::Work,
                parent: None,
                contract: contract(name),
                depends_on: Default::default(),
            });
            operations.push(Operation::Ready {
                work_id: name.into(),
            });
        }
        let command = service
            .prepare_command(&owner, "initial", operations)
            .unwrap();
        let receipt = service.execute(&owner, &command).unwrap();
        enroll(
            &mut caller,
            &json!({"status":"committed","receipt":receipt}).to_string(),
        );
        Self {
            caller,
            service,
            owner,
            runtime,
            work: receipt.ids["target"].clone(),
            sibling: receipt.ids["sibling"].clone(),
            _root: root,
        }
    }

    fn fail(&mut self, turn: usize) -> Snapshot {
        if turn > 1 {
            let reopen = self
                .service
                .prepare_command(
                    &self.owner,
                    &format!("reopen-{turn}"),
                    vec![Operation::Reopen {
                        work_id: self.work.clone(),
                    }],
                )
                .unwrap();
            self.service.execute(&self.owner, &reopen).unwrap();
        }
        let dispatch = self
            .service
            .prepare_command(
                &self.owner,
                &format!("start-{turn}"),
                vec![Operation::Start {
                    work_id: self.work.clone(),
                    temp_id: "assign".into(),
                    workspace: None,
                }],
            )
            .unwrap();
        let receipt = self.service.work_dispatch(&self.owner, &dispatch).unwrap();
        enroll(
            &mut self.caller,
            &json!({"status":"accepted_for_dispatch","receipt":receipt}).to_string(),
        );
        let assignment_id = receipt.ids["assign"].clone();
        let board = self.service.published().unwrap().1;
        let key = &board.assignments[&assignment_id].dispatch_key;
        let receipt = RuntimeReceipt {
            dispatch_key: key.clone(),
            spec_hash: board.intents[key].spec_hash.clone(),
            run_id: format!("run-{turn}"),
            session_id: format!("worker-{turn}"),
        };
        let stop = self
            .service
            .prepare_command(
                &self.runtime,
                &format!("failed-{turn}"),
                vec![
                    Operation::Admitted {
                        assignment_id: assignment_id.clone(),
                        receipt: receipt.clone(),
                    },
                    Operation::Running {
                        assignment_id: assignment_id.clone(),
                    },
                    Operation::RuntimeStopped {
                        assignment_id,
                        receipt,
                        completed: false,
                    },
                ],
            )
            .unwrap();
        self.service.execute(&self.runtime, &stop).unwrap();
        self.service.published().unwrap().1
    }

    fn guidance(&mut self, board: &Snapshot) -> String {
        let Decision::Reconsider(text) = reconcile(&mut self.caller, board, 1) else {
            panic!("expected a recovery decision")
        };
        assert!(text.contains(&self.work), "{text}");
        self.caller = serde_json::from_value(json!(self.caller)).unwrap();
        assert!(matches!(
            reconcile(&mut self.caller, board, 1),
            Decision::Stop
        ));
        text
    }
}

#[test]
fn objective_replan_distinguishes_repeated_failure_new_approach_and_proven_effects() {
    let mut s = Scenario::new();
    let first = s.fail(1);
    let advice = s.guidance(&first);
    assert!(advice.contains("bounded investigation") && advice.contains(&s.sibling));
    let second = s.fail(2);
    let second_caller = s.caller.clone();
    let repeated = s.guidance(&second);
    assert!(repeated.contains("different authorized route") && !repeated.contains(&s.sibling));
    let mut edited = second.clone();
    let id = edited.tickets[&s.work].active_assignment.as_ref().unwrap();
    edited
        .assignments
        .get_mut(id)
        .unwrap()
        .plan
        .steps
        .push(LocalStep {
            id: "new-plan".into(),
            parent: None,
            title: "self-reported progress".into(),
            completed: true,
            status: None,
        });
    s.caller = second_caller.clone();
    let advice = s.guidance(&edited);
    assert!(advice.contains("changed checklist") && !advice.contains("self-reported progress"));
    for (state, expected) in [
        (EffectState::FailedBeforeEffect, "bounded investigation"),
        (EffectState::Succeeded, "preserve valid results"),
        (EffectState::OutcomeUnknown, "Do not retry"),
    ] {
        let mut observed = second.clone();
        let id = observed.tickets[&s.work]
            .active_assignment
            .as_ref()
            .unwrap();
        observed.assignments.get_mut(id).unwrap().effects.insert(
            "alternate".into(),
            Effect {
                action_fingerprint: "different-action".into(),
                state,
                provider_receipt: Some("durable-proof".into()),
                artifact: None,
                file_intent: None,
            },
        );
        s.caller = second_caller.clone();
        let advice = s.guidance(&observed);
        assert!(advice.contains(expected), "{advice}");
    }
    let third = s.fail(3);
    assert!(s.guidance(&third).contains("Stop retries"));
    let fourth = s.fail(4);
    assert!(matches!(
        reconcile(&mut s.caller, &fourth, 1),
        Decision::Stop
    ));
}

#[test]
fn objective_replan_does_not_follow_stale_or_unconfirmed_attempts() {
    let mut s = Scenario::new();
    let first = s.fail(1);
    s.guidance(&first);
    let before = s.caller.clone();
    let second = s.fail(2);
    let id = second.tickets[&s.work].active_assignment.as_ref().unwrap();
    assert!(matches!(
        reconcile(&mut before.clone(), &second, 1),
        Decision::Stop
    ));
    let mut running = second.clone();
    running.assignments.get_mut(id).unwrap().process_stopped = false;
    assert!(matches!(
        reconcile(&mut s.caller, &running, 1),
        Decision::Stop
    ));
    let mut denied = second.clone();
    denied.tickets.get_mut(&s.work).unwrap().paused = true;
    assert!(matches!(
        reconcile(&mut s.caller, &denied, 1),
        Decision::Stop
    ));
    let edit = s
        .service
        .prepare_command(
            &s.owner,
            "revised",
            vec![Operation::UpdateContract {
                work_id: s.work.clone(),
                contract: contract("Revised goal"),
            }],
        )
        .unwrap();
    s.service.execute(&s.owner, &edit).unwrap();
    let revised = s.service.published().unwrap().1;
    assert!(matches!(
        reconcile(&mut s.caller, &revised, 1),
        Decision::Stop
    ));
    let fresh = s.fail(3);
    assert!(s.guidance(&fresh).contains("bounded investigation"));
}
