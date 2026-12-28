use bamboo_tickets::*;
use std::{
    collections::BTreeSet,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Barrier,
    },
};

#[path = "support/work.rs"]
mod work;
use work::{authority, binding, command, contract, create, execute, supervisor};
fn user() -> Authority {
    authority(Principal::User {
        user_id: "human".into(),
    })
}
fn runtime() -> Authority {
    authority(Principal::Runtime)
}

#[test]
fn supervisor_mode_compatibility_preserves_sealed_binding_work_and_receipts() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("scope");
    let original = TicketService::open(&root, binding()).unwrap();
    let work_id = create(&original, "mode-independent", BTreeSet::new());
    let before = original.published().unwrap().1;
    drop(original);
    let before_head = std::fs::read(root.join("HEAD")).unwrap();
    let mut stable = binding();
    stable.binding_revision = 1;

    // Ordinary exact opening still refuses a different revision and changes no HEAD.
    let strict = TicketService::open(&root, stable.clone()).unwrap();
    assert!(matches!(strict.health(), Health::ReadOnly { .. }));
    assert!(strict.binding_mismatch());
    assert!(strict.published().is_err());
    drop(strict);
    assert_eq!(std::fs::read(root.join("HEAD")).unwrap(), before_head);

    let reopened = TicketService::open_supervisor_mode_compatible(&root, stable).unwrap();
    let after = reopened.published().unwrap().1;
    assert_eq!(reopened.health(), Health::Writable);
    assert_eq!(after.binding, before.binding);
    assert_eq!(
        canonical_bytes(&after.tickets[&work_id]).unwrap(),
        canonical_bytes(&before.tickets[&work_id]).unwrap()
    );
    assert_eq!(after.receipts, before.receipts);
    // Compatibility retains normal writer-restart fencing, not an old Worker lease.
    assert!(after.authority_epoch > before.authority_epoch);
}

#[test]
fn offline_supervisor_mode_compatibility_preserves_head_and_rejects_foreign_namespace() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("scope");
    let original = TicketService::open(&root, binding()).unwrap();
    let work = create(&original, "offline historical revision", BTreeSet::new());
    let before = original.published().unwrap();
    drop(original);
    let head = std::fs::read(root.join("HEAD")).unwrap();
    let mut stable = binding();
    stable.binding_revision = 1;
    assert!(TicketService::open_offline(&root, stable.clone()).is_err());
    let offline = TicketService::open_offline_supervisor_mode_compatible(&root, stable).unwrap();
    let after = offline.published().unwrap();
    assert!(matches!(offline.health(), Health::ReadOnly { .. }));
    assert_eq!(after.0, before.0);
    assert_eq!(after.1.seq, before.1.seq);
    assert_eq!(after.1.authority_epoch, before.1.authority_epoch);
    assert_eq!(after.1.binding, before.1.binding);
    assert_eq!(after.1.receipts, before.1.receipts);
    assert_eq!(
        canonical_bytes(&after.1.tickets[&work]).unwrap(),
        canonical_bytes(&before.1.tickets[&work]).unwrap()
    );
    assert!(
        TicketService::open_offline_supervisor_mode_compatible(&root, binding()).is_err(),
        "offline inspection retains the same OS writer lock"
    );
    drop(offline);
    for field in ["scope", "supervisor", "zero"] {
        let mut wrong = binding();
        wrong.binding_revision = 1;
        match field {
            "scope" => wrong.scope_id = "foreign namespace".into(),
            "supervisor" => wrong.supervisor_session_id = "foreign supervisor".into(),
            _ => wrong.binding_revision = 0,
        }
        assert!(
            TicketService::open_offline_supervisor_mode_compatible(&root, wrong).is_err(),
            "{field}"
        );
        assert_eq!(std::fs::read(root.join("HEAD")).unwrap(), head);
    }
    assert!(TicketService::open_offline_supervisor_mode_compatible(
        dir.path().join("missing"),
        binding()
    )
    .is_err());
    assert!(!dir.path().join("missing").exists());
}

#[test]
fn supervisor_mode_compatibility_denies_other_namespaces_and_zero_revision() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("scope");
    drop(TicketService::open(&root, binding()).unwrap());
    let head = std::fs::read(root.join("HEAD")).unwrap();
    for field in ["scope", "supervisor", "revision"] {
        let mut wrong = binding();
        match field {
            "scope" => wrong.scope_id = "other-incarnation".into(),
            "supervisor" => wrong.supervisor_session_id = "ordinary-root".into(),
            _ => wrong.binding_revision = 0,
        }
        let denied = TicketService::open_supervisor_mode_compatible(&root, wrong).unwrap();
        assert!(matches!(denied.health(), Health::ReadOnly { .. }));
        assert!(denied.binding_mismatch());
        assert!(denied.published().is_err());
        drop(denied);
        assert_eq!(std::fs::read(root.join("HEAD")).unwrap(), head);
    }
}

#[test]
fn empty_update_and_dispatch_do_not_publish_or_invalidate_a_valid_command() {
    for dispatch in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let service = TicketService::open(dir.path(), binding()).unwrap();
        let before = service.published().unwrap();
        let valid = command(
            &service,
            "valid-after-empty",
            vec![Operation::Create {
                temp_id: "work".into(),
                kind: TicketKind::Work,
                parent: None,
                contract: contract("unchanged CAS"),
                depends_on: BTreeSet::new(),
            }],
        );
        let empty = command(&service, "empty", vec![]);
        let result = if dispatch {
            service.work_dispatch(&user(), &empty)
        } else {
            service.work_update(&user(), &empty)
        };
        assert!(
            matches!(result, Err(Error::InvalidTransition(_))),
            "{dispatch}: {result:?}"
        );
        assert_eq!(
            serde_json::to_value(service.published().unwrap()).unwrap(),
            serde_json::to_value(before).unwrap()
        );
        assert!(!service
            .published()
            .unwrap()
            .1
            .receipts
            .contains_key("empty"));
        service.execute(&user(), &valid).unwrap();
    }
}

#[test]
fn bounded_answer_does_not_require_unstarted_dependencies_to_be_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let upstream = create(&service, "pending upstream", BTreeSet::new());
    let work = create(
        &service,
        "unstarted dependent",
        BTreeSet::from([upstream.clone()]),
    );
    let question = execute(
        &service,
        &supervisor(),
        "dependent-question",
        vec![Operation::Ask {
            work_id: work.clone(),
            temp_id: "question".into(),
            prompt: "Which color?".into(),
            action: None,
        }],
    )
    .ids["question"]
        .clone();
    let answer = execute(
        &service,
        &user(),
        "early-answer",
        vec![Operation::Answer {
            request_id: question.clone(),
            prompt_revision: 1,
            answer: "green".into(),
        }],
    );
    let snapshot = service.published().unwrap().1;
    assert_eq!(snapshot.requests[&question].status, RequestStatus::Answered);
    assert_eq!(
        snapshot.requests[&question].answer.as_deref(),
        Some("green")
    );
    assert_eq!(snapshot.tickets[&upstream].state, WorkState::Ready);
    assert!(snapshot.assignments.is_empty());
    assert_eq!(snapshot.receipts["early-answer"], answer);
    let start = service
        .prepare_command(
            &supervisor(),
            "premature-start",
            vec![Operation::Start {
                work_id: work,
                temp_id: "assignment".into(),
                workspace: None,
            }],
        )
        .unwrap();
    assert!(matches!(
        service.execute(&supervisor(), &start),
        Err(Error::ResourceBlocked(_))
    ));
    assert!(service.published().unwrap().1.assignments.is_empty());
}

#[test]
fn oversized_answers_leave_requests_open_and_allow_bounded_resume() {
    for cumulative in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let service = TicketService::open(dir.path(), binding()).unwrap();
        let work = create(&service, "bounded answer", BTreeSet::new());
        let mut questions = vec![];
        for index in 0..if cumulative { 2 } else { 1 } {
            questions.push(
                execute(
                    &service,
                    &supervisor(),
                    &format!("question-{index}"),
                    vec![Operation::Ask {
                        work_id: work.clone(),
                        temp_id: "question".into(),
                        prompt: "bounded prompt".into(),
                        action: None,
                    }],
                )
                .ids["question"]
                    .clone(),
            );
        }
        if cumulative {
            execute(
                &service,
                &user(),
                "first-answer",
                vec![Operation::Answer {
                    request_id: questions[0].clone(),
                    prompt_revision: 1,
                    answer: "a".repeat(35000),
                }],
            );
        }
        let request = questions.last().unwrap();
        let before = service.published().unwrap();
        let result = service.execute(
            &user(),
            &command(
                &service,
                "oversized-answer",
                vec![Operation::Answer {
                    request_id: request.clone(),
                    prompt_revision: 1,
                    answer: if cumulative {
                        "b".repeat(35000)
                    } else {
                        "\"".repeat(40000)
                    },
                }],
            ),
        );
        assert!(
            matches!(result, Err(Error::ContextBudgetExceeded)),
            "{cumulative}: error={:?}",
            result.as_ref().err()
        );
        assert_eq!(
            serde_json::to_value(service.published().unwrap()).unwrap(),
            serde_json::to_value(before).unwrap()
        );
        assert_eq!(
            service.published().unwrap().1.requests[request].status,
            RequestStatus::Open
        );
        execute(
            &service,
            &user(),
            "bounded-retry",
            vec![Operation::Answer {
                request_id: request.clone(),
                prompt_revision: 1,
                answer: "short".into(),
            }],
        );
        let (assignment, _) = start(&service, &work, "bounded-resume");
        assert!(
            canonical_bytes(
                &service
                    .child_context_packet(&supervisor(), &assignment, WORK_CONTEXT_BYTES_LIMIT)
                    .unwrap()
            )
            .unwrap()
            .len()
                <= WORK_CONTEXT_BYTES_LIMIT
        );
    }
}

fn submit_stopped_work(service: &TicketService, work: &str, label: &str) -> String {
    let (id, worker) = start(service, work, &format!("{label}-start"));
    let submission = submit(service, &id, &worker, &format!("{label}-submit"));
    confirm_submission_stopped(service, &submission);
    submission
}

fn complete_work(service: &TicketService, work: &str, label: &str) {
    let submission_id = submit_stopped_work(service, work, label);
    execute(
        service,
        &user(),
        &format!("{label}-accept"),
        vec![Operation::Accept {
            work_id: work.into(),
            submission_id,
            evidence: vec!["reviewed".into()],
        }],
    );
}

#[test]
fn revoking_accepted_input_cancels_active_dependents_without_releasing_stop_proof() {
    for mode in ["reopen", "cancel", "steer"] {
        let dir = tempfile::tempdir().unwrap();
        let service = TicketService::open(dir.path(), binding()).unwrap();
        let upstream = create(&service, "upstream", BTreeSet::new());
        let dependent = create(&service, "dependent", BTreeSet::from([upstream.clone()]));
        complete_work(&service, &upstream, "upstream");
        let (id, worker) = start(&service, &dependent, "dependent-start");
        let operation = match mode {
            "reopen" => Operation::Reopen {
                work_id: upstream.clone(),
            },
            "cancel" => Operation::Cancel {
                work_id: upstream.clone(),
            },
            "steer" => Operation::UpdateContract {
                work_id: upstream.clone(),
                contract: contract("changed upstream"),
            },
            _ => unreachable!(),
        };
        execute(&service, &user(), "revoke", vec![operation]);
        let snapshot = service.published().unwrap().1;
        assert_eq!(snapshot.tickets[&dependent].state, WorkState::Blocked);
        assert_eq!(
            snapshot.assignments[&id].state,
            AssignmentState::Cancelling,
            "{mode}"
        );
        assert!(!snapshot.assignments[&id].process_stopped);
        assert_eq!(
            snapshot.tickets[&dependent].active_assignment.as_deref(),
            Some(id.as_str())
        );
        assert!(service.authorize_tool(&worker, "Task").is_err());
    }
}

fn replace_rejected_input(service: &TicketService) -> (String, String, String) {
    let old = create(service, "old", BTreeSet::new());
    let new = create(service, "new", BTreeSet::new());
    complete_work(service, &old, "old");
    complete_work(service, &new, "new");
    let work = create(service, "delivery", BTreeSet::from([old.clone()]));
    let submission_id = submit_stopped_work(service, &work, "original");
    execute(
        service,
        &user(),
        "switch",
        vec![
            Operation::Reject {
                work_id: work.clone(),
                submission_id,
                reason: "Use the replacement input".into(),
            },
            Operation::SetDependencies {
                work_id: work.clone(),
                depends_on: BTreeSet::from([new.clone()]),
            },
        ],
    );
    (old, new, work)
}

#[test]
fn replanned_work_keeps_running_when_the_old_input_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let (old, new, work) = replace_rejected_input(&service);
    let (id, worker) = start(&service, &work, "replacement");
    execute(
        &service,
        &user(),
        "reopen",
        vec![Operation::Reopen { work_id: old }],
    );
    let board = service.published().unwrap().1;
    assert_eq!(board.assignments[&id].state, AssignmentState::Running);
    assert_eq!(board.assignments[&id].dependency_inputs[0].work_id, new);
    service.authorize_tool(&worker, "Task").unwrap();
}

#[test]
fn replanned_delivery_only_propagates_revocation_from_the_current_input_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let (old, new, work) = replace_rejected_input(&service);
    complete_work(&service, &work, "replacement");
    drop(service);
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let downstream = create(&service, "downstream", BTreeSet::from([work.clone()]));
    let (id, _) = start(&service, &downstream, "downstream");
    execute(
        &service,
        &user(),
        "cancel-old",
        vec![Operation::Cancel { work_id: old }],
    );
    let board = service.published().unwrap().1;
    assert!(board.objective_complete(&work));
    assert_eq!(board.assignments[&id].state, AssignmentState::Running);

    execute(
        &service,
        &user(),
        "cancel-new",
        vec![Operation::Cancel { work_id: new }],
    );
    let board = service.published().unwrap().1;
    assert!(board.tickets[&work].accepted_submission.is_none());
    assert_eq!(board.tickets[&work].state, WorkState::Blocked);
    assert_eq!(board.tickets[&downstream].state, WorkState::Blocked);
    assert_eq!(board.assignments[&id].state, AssignmentState::Cancelling);
}

#[test]
fn replanned_work_must_consume_a_readded_input_before_revocation_can_block_it() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let (old, _, work) = replace_rejected_input(&service);
    execute(
        &service,
        &user(),
        "readd",
        vec![Operation::SetDependencies {
            work_id: work.clone(),
            depends_on: BTreeSet::from([old.clone()]),
        }],
    );
    execute(
        &service,
        &user(),
        "update-old",
        vec![Operation::UpdateContract {
            work_id: old,
            contract: contract("changed"),
        }],
    );
    let board = service.published().unwrap().1;
    assert_eq!(board.tickets[&work].state, WorkState::Ready);
    assert!(!board.dependencies_ready(&board.tickets[&work]));
}

#[test]
fn adapter_source_does_not_grant_worker_authority() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let initial_seq = service.published().unwrap().1.seq;
    let source = CommandSource::WorkerTask {
        arguments: serde_json::json!({"tasks":[]}),
    };
    assert!(matches!(
        service.prepare_source_command(&user(), "fake", vec![], source.clone()),
        Err(Error::ScopeDenied(_))
    ));
    let mut cmd = command(&service, "fake", vec![]);
    cmd.source = Some(source);
    assert!(matches!(
        service.execute(&supervisor(), &cmd),
        Err(Error::ScopeDenied(_))
    ));
    assert_eq!(service.published().unwrap().1.seq, initial_seq);
}
fn start(service: &TicketService, work: &str, op: &str) -> (String, Authority) {
    let id = execute(
        service,
        &supervisor(),
        op,
        vec![Operation::Start {
            work_id: work.into(),
            temp_id: "assignment".into(),
            workspace: None,
        }],
    )
    .ids["assignment"]
        .clone();
    let snapshot = service.published().unwrap().1;
    let a = &snapshot.assignments[&id];
    let receipt = RuntimeReceipt {
        dispatch_key: a.dispatch_key.clone(),
        spec_hash: snapshot.intents[&a.dispatch_key].spec_hash.clone(),
        run_id: format!("run-{id}"),
        session_id: format!("session-{id}"),
    };
    execute(
        service,
        &runtime(),
        &format!("admit-{id}"),
        vec![
            Operation::Admitted {
                assignment_id: id.clone(),
                receipt: receipt.clone(),
            },
            Operation::Running {
                assignment_id: id.clone(),
            },
        ],
    );
    let worker = authority(Principal::Worker {
        assignment_id: id.clone(),
        generation: a.generation,
        run_id: receipt.run_id,
        session_id: receipt.session_id,
    });
    (id, worker)
}
fn confirm_submission_stopped(service: &TicketService, submission: &str) {
    let snapshot = service.published().unwrap().1;
    let a = &snapshot.assignments[&snapshot.submissions[submission].assignment_id];
    execute(
        service,
        &runtime(),
        &format!("fixture-stop-{submission}"),
        vec![Operation::RuntimeStopped {
            assignment_id: a.id.clone(),
            receipt: a.runtime.clone().unwrap(),
            completed: true,
        }],
    );
}

fn submit(service: &TicketService, id: &str, worker: &Authority, op: &str) -> String {
    let artifact = service.store_artifact(&runtime(), b"result").unwrap();
    submit_artifact(service, id, worker, op, artifact)
}

fn submit_artifact(
    service: &TicketService,
    id: &str,
    worker: &Authority,
    op: &str,
    artifact: Artifact,
) -> String {
    execute(
        service,
        worker,
        op,
        vec![Operation::Submit {
            assignment_id: id.into(),
            temp_id: "submission".into(),
            artifacts: vec![artifact],
            evidence: vec!["verified output".into()],
        }],
    )
    .ids["submission"]
        .clone()
}

#[test]
fn artifact_check_resumes_after_restart_and_rework_keeps_exact_submission_identity() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let work = create(&service, "verified result", BTreeSet::new());
    let expected = content_hash(b"result");
    let rule = Operation::SetArtifactVerification {
        work_id: work.clone(),
        expected_sha256: Some(expected.clone()),
        required_new_files: Default::default(),
    };
    assert!(matches!(
        service.execute(
            &supervisor(),
            &command(&service, "model-rule", vec![rule.clone()])
        ),
        Err(Error::ScopeDenied(_))
    ));
    execute(&service, &user(), "owner-rule", vec![rule]);

    let (first_assignment, first_worker) = start(&service, &work, "first-start");
    let original_packet = service
        .child_context_packet(&first_worker, &first_assignment, 4096)
        .unwrap();
    let original_budget = canonical_bytes(&original_packet).unwrap().len();
    let wrong = service.store_artifact(&runtime(), b"wrong result").unwrap();
    let first = submit_artifact(
        &service,
        &first_assignment,
        &first_worker,
        "first-submit",
        wrong,
    );
    let accept = |id: &str| Operation::Accept {
        work_id: work.clone(),
        submission_id: id.into(),
        evidence: vec!["owner reviewed".into()],
    };
    assert!(matches!(
        service.execute(
            &user(),
            &command(&service, "before-stop", vec![accept(&first)])
        ),
        Err(Error::ResourceBlocked(_))
    ));
    drop(service);

    let service = TicketService::open(dir.path(), binding()).unwrap();
    let pending = service.published().unwrap().1;
    assert_eq!(
        pending.tickets[&work].current_submission.as_ref(),
        Some(&first)
    );
    assert_eq!(
        pending.submissions[&first]
            .artifact_verification
            .as_ref()
            .unwrap()
            .status,
        ArtifactVerificationStatus::Pending
    );
    confirm_submission_stopped(&service, &first);
    let rejected = service.published().unwrap().1;
    assert!(rejected.delivery_submission(&work, &first).is_none());
    assert_eq!(rejected.tickets[&work].state, WorkState::Ready);
    assert!(rejected.tickets[&work].current_submission.is_none());
    assert_eq!(
        rejected.submissions[&first]
            .artifact_verification
            .as_ref()
            .unwrap()
            .status,
        ArtifactVerificationStatus::Failed
    );

    let (second_assignment, second_worker) = start(&service, &work, "rework-start");
    let packet = service
        .child_context_packet(&second_worker, &second_assignment, 4096)
        .unwrap();
    assert!(packet.result_contract.contains(&expected));
    assert!(packet.rework_hint.as_deref().unwrap().contains(&first));
    let tight_packet = service
        .child_context_packet(&second_worker, &second_assignment, original_budget)
        .unwrap();
    assert_eq!(tight_packet.contract, original_packet.contract);
    assert_eq!(
        tight_packet.result_contract,
        original_packet.result_contract
    );
    assert!(tight_packet.rework_hint.is_none());
    let before_submit = service.published().unwrap().1;
    let receipt = before_submit.assignments[&second_assignment]
        .runtime
        .clone()
        .unwrap();
    execute(
        &service,
        &runtime(),
        "rework-stopped",
        vec![Operation::RuntimeStopped {
            assignment_id: second_assignment.clone(),
            receipt,
            completed: true,
        }],
    );
    let second = submit(
        &service,
        &second_assignment,
        &second_worker,
        "rework-submit",
    );
    let verified = service.published().unwrap().1;
    assert!(verified.delivery_submission(&work, &first).is_none());
    assert!(verified.delivery_submission(&work, &second).is_some());
    let mut changed = verified.clone();
    changed.tickets.get_mut(&work).unwrap().contract_revision += 1;
    assert!(changed.delivery_submission(&work, &second).is_none());
    let mut stale = verified.clone();
    stale.submissions.get_mut(&second).unwrap().stale = true;
    assert!(stale.delivery_submission(&work, &second).is_none());
    assert_eq!(verified.tickets[&work].state, WorkState::Submitted);
    assert_eq!(
        verified.tickets[&work].current_submission.as_ref(),
        Some(&second)
    );
    assert_eq!(
        verified.submissions[&second]
            .artifact_verification
            .as_ref()
            .unwrap()
            .status,
        ArtifactVerificationStatus::Passed
    );
    for (principal, submission) in [(user(), &first), (supervisor(), &second)] {
        assert!(service
            .execute(
                &principal,
                &command(&service, "invalid-accept", vec![accept(submission)])
            )
            .is_err());
    }
    execute(&service, &user(), "accept-rework", vec![accept(&second)]);
    assert!(service
        .published()
        .unwrap()
        .1
        .delivery_submission(&work, &second)
        .is_some());
    assert_eq!(
        service.published().unwrap().1.tickets[&work].accepted_submission,
        Some(second)
    );
}

#[test]
fn unmanaged_hash_claims_fail_and_repeated_failures_stop_automatic_rework() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let work = create(&service, "must include a managed artifact", BTreeSet::new());
    let claimed = Artifact {
        uri: "artifact://unmanaged/claim".into(),
        sha256: content_hash(b"correct bytes"),
    };
    execute(
        &service,
        &user(),
        "require-managed-result",
        vec![Operation::SetArtifactVerification {
            work_id: work.clone(),
            expected_sha256: Some(claimed.sha256.clone()),
            required_new_files: Default::default(),
        }],
    );

    for (attempt, expected_state) in [(1, WorkState::Ready), (2, WorkState::Blocked)] {
        let (assignment, worker) = start(&service, &work, &format!("start-{attempt}"));
        let id = submit_artifact(
            &service,
            &assignment,
            &worker,
            &format!("submit-{attempt}"),
            claimed.clone(),
        );
        confirm_submission_stopped(&service, &id);
        let snapshot = service.published().unwrap().1;
        assert_eq!(snapshot.tickets[&work].state, expected_state);
        assert_eq!(
            snapshot.submissions[&id]
                .artifact_verification
                .as_ref()
                .unwrap()
                .status,
            ArtifactVerificationStatus::Failed
        );
        assert!(snapshot.tickets[&work].accepted_submission.is_none());
    }
    assert!(matches!(
        service.execute(
            &supervisor(),
            &command(
                &service,
                "third-start",
                vec![Operation::Start {
                    work_id: work,
                    temp_id: "assignment".into(),
                    workspace: None,
                }]
            ),
        ),
        Err(Error::InvalidTransition(_))
    ));
}

#[test]
fn managed_artifact_bytes_are_scoped_manifest_reachable_and_backup_verified() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("scope");
    let service = TicketService::open(&root, binding()).unwrap();
    let work = create(&service, "Artifact", BTreeSet::new());
    let (id, worker) = start(&service, &work, "start-artifact");
    assert!(service
        .store_artifact(&worker, b"forged host bytes")
        .is_err());
    let bytes = "完整 canonical output\nwith evidence".as_bytes();
    let artifact = service.store_artifact(&runtime(), bytes).unwrap();
    assert_eq!(artifact.sha256, content_hash(bytes));
    assert!(service.read_artifact(&user(), &artifact, 65536).is_err());
    let seq = service.published().unwrap().1.seq;
    let missing = Artifact {
        uri: format!("{}{}", store::MANAGED_ARTIFACT_PREFIX, "0".repeat(64)),
        sha256: "0".repeat(64),
    };
    assert!(service
        .execute(
            &worker,
            &command(
                &service,
                "missing-bytes",
                vec![Operation::Submit {
                    assignment_id: id.clone(),
                    temp_id: "s".into(),
                    artifacts: vec![missing],
                    evidence: vec!["declared hash is insufficient".into()],
                }]
            )
        )
        .is_err());
    assert_eq!(service.published().unwrap().1.seq, seq);
    execute(
        &service,
        &worker,
        "real-bytes",
        vec![Operation::Submit {
            assignment_id: id,
            temp_id: "s".into(),
            artifacts: vec![artifact.clone()],
            evidence: vec!["Host checkpoint".into()],
        }],
    );
    assert_eq!(
        service.read_artifact(&worker, &artifact, 65536).unwrap(),
        bytes
    );
    assert!(matches!(
        service.read_artifact(&user(), &artifact, 1),
        Err(Error::ContextBudgetExceeded)
    ));
    let sibling = create(&service, "Sibling", BTreeSet::new());
    let (_, sibling_worker) = start(&service, &sibling, "start-sibling");
    assert!(matches!(
        service.read_artifact(&sibling_worker, &artifact, 65536),
        Err(Error::ScopeDenied(_))
    ));
    let backup = dir.path().join("backup");
    let commit = service.export(&backup).unwrap();
    let copy = TicketService::open(&backup, binding()).unwrap();
    assert!(matches!(copy.health(), Health::ReadOnly { .. }));
    assert_eq!(copy.published().unwrap().0, commit);
    assert_eq!(
        copy.read_artifact(&user(), &artifact, 65536).unwrap(),
        bytes
    );
    drop(copy);
    std::fs::write(backup.join("objects").join(&artifact.sha256), b"truncated").unwrap();
    let damaged = TicketService::open(&backup, binding()).unwrap();
    assert!(matches!(damaged.health(), Health::ReadOnly { .. }));
    assert!(damaged.published().is_err());
}

#[test]
fn single_work_closed_loop_requires_exact_submission_and_user_acceptance() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let work = create(&service, "A", BTreeSet::new());
    let (id, worker) = start(&service, &work, "start-A");
    let snapshot = service.published().unwrap().1;
    assert!(snapshot.assignments[&id].plan.steps.is_empty());
    assert_eq!(snapshot.intents.len(), 1);
    service.authorize_tool(&worker, "Task").unwrap();
    assert!(service.authorize_tool(&worker, "Shell").is_err());
    let submission = submit(&service, &id, &worker, "submit-A");
    assert_eq!(
        service.published().unwrap().1.tickets[&work].state,
        WorkState::Submitted
    );
    let accept = vec![Operation::Accept {
        work_id: work.clone(),
        submission_id: submission.clone(),
        evidence: vec!["User reviewed".into()],
    }];
    assert!(service
        .execute(
            &supervisor(),
            &command(&service, "auto-accept", accept.clone())
        )
        .is_err());
    confirm_submission_stopped(&service, &submission);
    execute(&service, &user(), "accept-A", accept);
    assert_eq!(
        service.published().unwrap().1.tickets[&work].accepted_submission,
        Some(submission)
    );
    assert!(service.authorize_tool(&worker, "Task").is_err());
}

/// Technical rejection and rework must not mint final User acceptance.
#[test]
fn supervisor_rejection_rework_preserves_exact_evidence_and_user_acceptance() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let work = create(&service, "exact answer=42", BTreeSet::new());
    let dependent = create(&service, "consumer", BTreeSet::from([work.clone()]));
    let (first, first_worker) = start(&service, &work, "first-start");
    let bad = service.store_artifact(&runtime(), b"answer=41").unwrap();
    let good = service.store_artifact(&runtime(), b"answer=42").unwrap();
    let submit_operation =
        |assignment: &str, artifact: Artifact, evidence: Vec<String>| Operation::Submit {
            assignment_id: assignment.into(),
            temp_id: "submission".into(),
            artifacts: vec![artifact],
            evidence,
        };
    // Bytes and evidence are required before a result enters review at all.
    for (name, artifact, evidence) in [
        ("missing-evidence", bad.clone(), vec![]),
        (
            "wrong-hash",
            Artifact {
                uri: bad.uri.clone(),
                sha256: good.sha256.clone(),
            },
            vec!["claimed".into()],
        ),
        (
            "missing-object",
            Artifact {
                uri: format!("{}{}", store::MANAGED_ARTIFACT_PREFIX, "0".repeat(64)),
                sha256: "0".repeat(64),
            },
            vec!["claimed".into()],
        ),
    ] {
        let before = canonical_bytes(&service.published().unwrap()).unwrap();
        assert!(
            service
                .execute(
                    &first_worker,
                    &command(
                        &service,
                        name,
                        vec![submit_operation(&first, artifact, evidence)]
                    )
                )
                .is_err(),
            "{name}"
        );
        assert_eq!(
            canonical_bytes(&service.published().unwrap()).unwrap(),
            before,
            "{name}"
        );
    }
    let stop = |assignment: &str, id: &str| {
        let receipt = service.published().unwrap().1.assignments[assignment]
            .runtime
            .clone()
            .unwrap();
        execute(
            &service,
            &runtime(),
            id,
            vec![Operation::RuntimeStopped {
                assignment_id: assignment.into(),
                receipt,
                completed: true,
            }],
        );
    };
    stop(&first, "first-stopped");
    let rejected_submission = execute(
        &service,
        &first_worker,
        "bad-submit",
        vec![submit_operation(
            &first,
            bad.clone(),
            vec!["canonical output hash".into()],
        )],
    )
    .ids["submission"]
        .clone();
    assert_eq!(
        service.read_artifact(&supervisor(), &bad, 1024).unwrap(),
        b"answer=41"
    );
    let reject_operation = |submission: &str, reason: &str| Operation::Reject {
        work_id: work.clone(),
        submission_id: submission.into(),
        reason: reason.into(),
    };
    for (name, who, submission, reason) in [
        (
            "runtime-reject",
            runtime(),
            rejected_submission.as_str(),
            "bad output",
        ),
        (
            "worker-reject",
            first_worker.clone(),
            rejected_submission.as_str(),
            "bad output",
        ),
        (
            "wrong-submission",
            supervisor(),
            "not-current",
            "bad output",
        ),
        (
            "missing-reason",
            supervisor(),
            rejected_submission.as_str(),
            "",
        ),
    ] {
        let before = canonical_bytes(&service.published().unwrap()).unwrap();
        assert!(
            service
                .execute(
                    &who,
                    &command(&service, name, vec![reject_operation(submission, reason)])
                )
                .is_err(),
            "{name}"
        );
        assert_eq!(
            canonical_bytes(&service.published().unwrap()).unwrap(),
            before,
            "{name}"
        );
    }
    let blocked_dependency = |id: &str| {
        let before = canonical_bytes(&service.published().unwrap()).unwrap();
        let attempted = command(
            &service,
            id,
            vec![Operation::Start {
                work_id: dependent.clone(),
                temp_id: "consumer".into(),
                workspace: None,
            }],
        );
        assert!(matches!(
            service.execute(&supervisor(), &attempted),
            Err(Error::ResourceBlocked(_))
        ));
        assert_eq!(
            canonical_bytes(&service.published().unwrap()).unwrap(),
            before
        );
    };
    blocked_dependency("consumer-before-reject");
    let rejected_history =
        canonical_bytes(&service.published().unwrap().1.submissions[&rejected_submission]).unwrap();
    let rejection = command(&service, "reject-bad", vec![reject_operation(&rejected_submission,
        "Exact-byte criterion failed: expected answer=42, observed answer=41; correct only this artifact.")]);
    let rejection_receipt = service.execute(&supervisor(), &rejection).unwrap();
    let after_reject = service.published().unwrap().1;
    assert_eq!(after_reject.tickets[&work].state, WorkState::Ready);
    assert_eq!(after_reject.tickets[&work].current_submission, None);
    assert_eq!(
        canonical_bytes(&after_reject.submissions[&rejected_submission]).unwrap(),
        rejected_history
    );
    assert_eq!(
        service.execute(&supervisor(), &rejection).unwrap(),
        rejection_receipt
    );
    blocked_dependency("consumer-during-rework");
    let (second, second_worker) = start(&service, &work, "rework-start");
    assert_ne!(first, second);
    let snapshot = service.published().unwrap().1;
    assert_eq!(
        snapshot.assignments[&second].generation,
        snapshot.assignments[&first].generation + 1
    );
    assert!(snapshot.assignments[&first].process_stopped);
    assert!(service.authorize_tool(&first_worker, "Task").is_err());
    let feedback = service
        .child_context_packet(&second_worker, &second, 4096)
        .unwrap()
        .rework_hint
        .unwrap();
    assert!(feedback.contains(&rejected_submission));
    assert!(feedback.contains("observed answer=41"));
    stop(&second, "rework-stopped");
    let corrected = execute(
        &service,
        &second_worker,
        "good-submit",
        vec![submit_operation(
            &second,
            good.clone(),
            vec!["canonical corrected hash".into()],
        )],
    )
    .ids["submission"]
        .clone();
    assert_eq!(
        service.read_artifact(&supervisor(), &good, 1024).unwrap(),
        b"answer=42"
    );
    for (name, who, submission, evidence) in [
        (
            "stale-acceptance",
            user(),
            rejected_submission.clone(),
            vec!["old result".into()],
        ),
        (
            "missing-acceptance-evidence",
            user(),
            corrected.clone(),
            vec![],
        ),
        (
            "technical-is-not-user",
            supervisor(),
            corrected.clone(),
            vec!["all technical criteria pass".into()],
        ),
    ] {
        let before = canonical_bytes(&service.published().unwrap()).unwrap();
        assert!(
            service
                .execute(
                    &who,
                    &command(
                        &service,
                        name,
                        vec![Operation::Accept {
                            work_id: work.clone(),
                            submission_id: submission,
                            evidence,
                        }]
                    )
                )
                .is_err(),
            "{name}"
        );
        assert_eq!(
            canonical_bytes(&service.published().unwrap()).unwrap(),
            before,
            "{name}"
        );
    }
    let before_stale_reject = canonical_bytes(&service.published().unwrap()).unwrap();
    assert!(service
        .execute(
            &supervisor(),
            &command(
                &service,
                "late-rejection",
                vec![reject_operation(
                    &rejected_submission,
                    "late rejection of the old result"
                ),]
            )
        )
        .is_err());
    assert_eq!(
        canonical_bytes(&service.published().unwrap()).unwrap(),
        before_stale_reject
    );
    confirm_submission_stopped(&service, &corrected);
    blocked_dependency("consumer-after-technical-verification");
    execute(
        &service,
        &user(),
        "user-exact-acceptance",
        vec![Operation::Accept {
            work_id: work.clone(),
            submission_id: corrected.clone(),
            evidence: vec![format!("User reviewed exact bytes SHA256 {}", good.sha256)],
        }],
    );
    let snapshot = service.published().unwrap().1;
    assert_eq!(
        snapshot.tickets[&work].accepted_submission.as_deref(),
        Some(corrected.as_str())
    );
    assert!(snapshot.tickets[&work].contract.user_acceptance_required);
    // An exact old rejection replay returns its immutable receipt, never resets newer acceptance.
    assert_eq!(
        service.execute(&supervisor(), &rejection).unwrap(),
        rejection_receipt
    );
    assert_eq!(
        service.published().unwrap().1.tickets[&work].state,
        WorkState::Accepted
    );
    let (consumer, _) = start(&service, &dependent, "consumer-after-acceptance");
    assert_eq!(
        service.published().unwrap().1.assignments[&consumer].dependency_inputs[0].submission_id,
        corrected
    );
    assert_eq!(
        canonical_bytes(&service.published().unwrap().1.submissions[&rejected_submission]).unwrap(),
        rejected_history
    );
}

#[test]
fn owner_control_lookup_observes_the_original_request_without_executing_it() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let work_id = create(&service, "recover", BTreeSet::new());
    let pause = command(
        &service,
        "pause",
        vec![Operation::Pause {
            work_id: work_id.clone(),
            reason: "inspect first".into(),
        }],
    );
    let before = service.published().unwrap().0;
    let unseen = service.owner_control_receipt(&user(), &pause).unwrap();
    assert_eq!(unseen.committed_seq, None);
    assert_eq!(unseen.observed_seq, pause.expected_seq);
    assert_eq!(service.published().unwrap().0, before);

    let mut other = pause.clone();
    other.operation_id = "missed".into();
    let receipt = service.execute(&user(), &pause).unwrap();
    execute(
        &service,
        &user(),
        "resume",
        vec![Operation::Ready {
            work_id: work_id.clone(),
        }],
    );
    let (commit, current) = service.published().unwrap();
    let found = service.owner_control_receipt(&user(), &pause).unwrap();
    assert_eq!(found.committed_seq, Some(receipt.committed_seq));
    assert_eq!(found.observed_seq, current.seq);
    assert!(current.seq > receipt.committed_seq);
    let missing = service.owner_control_receipt(&user(), &other).unwrap();
    assert_eq!(missing.committed_seq, None);
    assert_eq!(missing.observed_seq, current.seq);

    for who in [
        supervisor(),
        runtime(),
        authority(Principal::User {
            user_id: "other".into(),
        }),
    ] {
        assert!(matches!(
            service.owner_control_receipt(&who, &pause),
            Err(Error::ScopeDenied(_))
        ));
    }
    let mut changed = pause.clone();
    changed.operations = vec![Operation::Pause {
        work_id: work_id.clone(),
        reason: "changed".into(),
    }];
    assert!(matches!(
        service.owner_control_receipt(&user(), &changed),
        Err(Error::IdempotencyConflict)
    ));
    other.expected_seq = current.seq + 1;
    assert!(matches!(
        service.owner_control_receipt(&user(), &other),
        Err(Error::RevisionConflict)
    ));
    for operations in [
        vec![],
        vec![Operation::Archive {
            ticket_id: work_id.clone(),
            archived: true,
        }],
        vec![
            Operation::Cancel {
                work_id: work_id.clone(),
            },
            Operation::Reopen { work_id },
        ],
    ] {
        let invalid = command(&service, "invalid", operations);
        assert!(matches!(
            service.owner_control_receipt(&user(), &invalid),
            Err(Error::InvalidTransition(_))
        ));
    }
    assert_eq!(service.published().unwrap().0, commit);
    drop(service);
    let restarted = TicketService::open(dir.path(), binding()).unwrap();
    assert!(matches!(
        restarted.owner_control_receipt(&user(), &pause),
        Err(Error::RevisionConflict)
    ));
    // Legacy idempotent mutation retries can still recover their exact pre-restart receipt.
    assert_eq!(restarted.execute(&user(), &pause).unwrap(), receipt);
}

#[test]
fn uncertain_publication_never_looks_like_an_absent_owner_control() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let work_id = create(&service, "fault", BTreeSet::new());
    let request = command(&service, "cancel", vec![Operation::Cancel { work_id }]);
    service.set_publication_fault(Some(Arc::new(|point| {
        if point == FaultPoint::AfterHeadRename {
            Err(std::io::Error::other("directory flush failed"))
        } else {
            Ok(())
        }
    })));
    assert!(service.execute(&user(), &request).is_err());
    assert!(matches!(
        service.owner_control_receipt(&user(), &request),
        Err(Error::AuthorityUnavailable(_))
    ));
}

#[test]
fn cas_receipt_replay_precedes_cas_and_checks_subject_and_payload() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let request = command(
        &service,
        "op",
        vec![Operation::Create {
            temp_id: "A".into(),
            kind: TicketKind::Work,
            parent: None,
            contract: contract("A"),
            depends_on: BTreeSet::new(),
        }],
    );
    let receipt = service.execute(&supervisor(), &request).unwrap();
    assert_eq!(service.execute(&supervisor(), &request).unwrap(), receipt);
    assert!(matches!(
        service.execute(&user(), &request),
        Err(Error::ScopeDenied(_))
    ));
    let mut changed = request.clone();
    changed.operations.clear();
    assert!(matches!(
        service.execute(&supervisor(), &changed),
        Err(Error::IdempotencyConflict)
    ));
    drop(service);
    let service = TicketService::open(dir.path(), binding()).unwrap();
    assert_eq!(service.execute(&supervisor(), &request).unwrap(), receipt);
    let cmd = command(
        &service,
        "race",
        vec![Operation::Archive {
            ticket_id: receipt.ids["A"].clone(),
            archived: true,
        }],
    );
    let barrier = Arc::new(Barrier::new(2));
    let handles: Vec<_> = (0..2)
        .map(|i| {
            let service = service.clone();
            let barrier = barrier.clone();
            let mut cmd = cmd.clone();
            cmd.operation_id = format!("race-{i}");
            std::thread::spawn(move || {
                barrier.wait();
                service.execute(&supervisor(), &cmd)
            })
        })
        .collect();
    let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(
        results
            .iter()
            .filter(|r| matches!(r, Err(Error::RevisionConflict)))
            .count(),
        1
    );
}

#[test]
fn graph_and_atomic_group_reject_cycles_work_containment_and_foreign_scope() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let a = create(&service, "A", BTreeSet::new());
    let b = create(&service, "B", BTreeSet::from([a.clone()]));
    let before = service.published().unwrap().0;
    let cycle = command(
        &service,
        "cycle",
        vec![Operation::SetDependencies {
            work_id: a.clone(),
            depends_on: BTreeSet::from([b]),
        }],
    );
    assert!(matches!(
        service.execute(&supervisor(), &cycle),
        Err(Error::DependencyCycle)
    ));
    assert_eq!(service.published().unwrap().0, before);
    let child = command(
        &service,
        "work-work",
        vec![Operation::Create {
            temp_id: "child".into(),
            kind: TicketKind::Work,
            parent: Some(a),
            contract: contract("child"),
            depends_on: BTreeSet::new(),
        }],
    );
    assert!(service.execute(&supervisor(), &child).is_err());
    let mut other = binding();
    other.scope_id = "foreign".into();
    assert!(matches!(
        service.execute(
            &Authority::from_verified_host(other, Principal::Runtime),
            &child
        ),
        Err(Error::ScopeDenied(_))
    ));
}

#[test]
fn five_plans_and_five_questions_are_independent_and_answered_out_of_order() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let mut rows = Vec::new();
    for name in ["A", "B", "C", "D", "E"] {
        let work = create(&service, name, BTreeSet::new());
        let (id, worker) = start(&service, &work, &format!("start-{name}"));
        execute(
            &service,
            &worker,
            &format!("plan-{name}"),
            vec![Operation::ReplacePlan {
                assignment_id: id.clone(),
                expected_plan_revision: 0,
                steps: vec![LocalStep {
                    id: name.into(),
                    parent: None,
                    title: format!("private {name}"),
                    completed: false,
                    status: None,
                }],
            }],
        );
        let request = execute(
            &service,
            &worker,
            &format!("ask-{name}"),
            vec![Operation::Ask {
                work_id: work.clone(),
                temp_id: "question".into(),
                prompt: format!("Question {name}"),
                action: None,
            }],
        )
        .ids["question"]
            .clone();
        rows.push((work, id, worker, request));
    }
    let attempt = command(
        &service,
        "write-sibling",
        vec![Operation::ReplacePlan {
            assignment_id: rows[1].1.clone(),
            expected_plan_revision: 1,
            steps: vec![],
        }],
    );
    assert!(matches!(
        service.execute(&rows[0].2, &attempt),
        Err(Error::ScopeDenied(_))
    ));
    for index in [4, 1, 3, 0, 2] {
        execute(
            &service,
            &user(),
            &format!("answer-{index}"),
            vec![Operation::Answer {
                request_id: rows[index].3.clone(),
                prompt_revision: 1,
                answer: format!("answer-{index}"),
            }],
        );
        let snapshot = service.published().unwrap().1;
        assert_eq!(
            snapshot
                .requests
                .values()
                .filter(|r| r.status == RequestStatus::Open)
                .count(),
            5 - snapshot
                .requests
                .values()
                .filter(|r| r.status == RequestStatus::Answered)
                .count()
        );
    }
    let snapshot = service.published().unwrap().1;
    for (index, (_, id, _, request)) in rows.iter().enumerate() {
        assert_eq!(
            snapshot.assignments[id].plan.steps[0].title,
            format!("private {}", ["A", "B", "C", "D", "E"][index])
        );
        assert_eq!(
            snapshot.requests[request].answer,
            Some(format!("answer-{index}"))
        );
    }
}

#[test]
fn approval_is_exact_question_answer_cannot_authorize_and_consumption_is_bound() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let work = create(&service, "A", BTreeSet::new());
    let (id, worker) = start(&service, &work, "start");
    let action = Action {
        kind: "payment".into(),
        target: "A".into(),
        data_hash: content_hash(b"data"),
        amount: Some("10 CNY".into()),
        permissions: BTreeSet::new(),
        risk: "test-only".into(),
    };
    let fingerprint = content_hash(&canonical_bytes(&action).unwrap());
    let req = execute(
        &service,
        &worker,
        "approval",
        vec![Operation::Ask {
            work_id: work.clone(),
            temp_id: "request".into(),
            prompt: "Approve payment A 10 CNY?".into(),
            action: Some(action),
        }],
    )
    .ids["request"]
        .clone();
    assert!(service
        .execute(
            &user(),
            &command(
                &service,
                "question-as-approve",
                vec![Operation::Answer {
                    request_id: req.clone(),
                    prompt_revision: 1,
                    answer: "可以".into()
                }]
            )
        )
        .is_err());
    assert!(service
        .execute(
            &user(),
            &command(
                &service,
                "wrong-fingerprint",
                vec![Operation::DecideApproval {
                    request_id: req.clone(),
                    prompt_revision: 1,
                    fingerprint: content_hash(b"20 CNY"),
                    approve: true
                }]
            )
        )
        .is_err());
    execute(
        &service,
        &user(),
        "approve",
        vec![Operation::DecideApproval {
            request_id: req.clone(),
            prompt_revision: 1,
            fingerprint: fingerprint.clone(),
            approve: true,
        }],
    );
    execute(
        &service,
        &worker,
        "consume",
        vec![Operation::ConsumeApproval {
            request_id: req.clone(),
            fingerprint: fingerprint.clone(),
            attempt_id: "attempt-A".into(),
        }],
    );
    assert!(service
        .execute(
            &worker,
            &command(
                &service,
                "consume-B",
                vec![Operation::ConsumeApproval {
                    request_id: req,
                    fingerprint: fingerprint.clone(),
                    attempt_id: "attempt-B".into()
                }]
            )
        )
        .is_err());
    execute(
        &service,
        &worker,
        "start-effect",
        vec![Operation::RecordEffect {
            assignment_id: id.clone(),
            attempt_id: "attempt-A".into(),
            effect: Effect {
                action_fingerprint: fingerprint,
                state: EffectState::Started,
                provider_receipt: None,
                artifact: None,
                file_intent: None,
            },
        }],
    );
    execute(
        &service,
        &runtime(),
        "unknown",
        vec![Operation::OutcomeUnknown {
            assignment_id: id.clone(),
            reason: "cannot confirm external effect".into(),
        }],
    );
    assert!(service.authorize_tool(&worker, "Task").is_err());
    assert!(service
        .execute(
            &runtime(),
            &command(
                &service,
                "unsafe-release",
                vec![Operation::ConfirmStopped {
                    assignment_id: id,
                    effects_reconciled: true
                }]
            )
        )
        .is_err());
}

#[test]
fn a_second_approval_cannot_overwrite_an_existing_action_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let work = create(&service, "A", BTreeSet::new());
    let (assignment, worker) = start(&service, &work, "start");
    let action = Action {
        kind: "payment".into(),
        target: "A".into(),
        data_hash: content_hash(b"data"),
        amount: Some("10 CNY".into()),
        permissions: BTreeSet::new(),
        risk: "fixture only".into(),
    };
    let fingerprint = content_hash(&canonical_bytes(&action).unwrap());
    let mut requests = Vec::new();
    for i in 0..2 {
        let request = execute(
            &service,
            &worker,
            &format!("ask-{i}"),
            vec![Operation::Ask {
                work_id: work.clone(),
                temp_id: "q".into(),
                prompt: "Approve the exact action".into(),
                action: Some(action.clone()),
            }],
        )
        .ids["q"]
            .clone();
        execute(
            &service,
            &user(),
            &format!("approve-{i}"),
            vec![Operation::DecideApproval {
                request_id: request.clone(),
                prompt_revision: 1,
                fingerprint: fingerprint.clone(),
                approve: true,
            }],
        );
        requests.push(request);
    }
    let consume = |request_id: &str, attempt_id: &str| Operation::ConsumeApproval {
        request_id: request_id.into(),
        fingerprint: fingerprint.clone(),
        attempt_id: attempt_id.into(),
    };
    execute(
        &service,
        &worker,
        "consume-first",
        vec![consume(&requests[0], "same-id")],
    );
    execute(
        &service,
        &worker,
        "started",
        vec![Operation::RecordEffect {
            assignment_id: assignment.clone(),
            attempt_id: "same-id".into(),
            effect: Effect {
                action_fingerprint: fingerprint.clone(),
                state: EffectState::Started,
                provider_receipt: None,
                artifact: None,
                file_intent: None,
            },
        }],
    );
    let before = service.published().unwrap();
    for (id, attempt) in [("collision", "same-id"), ("reserved", "worker-file/new")] {
        assert!(service
            .execute(
                &worker,
                &command(&service, id, vec![consume(&requests[1], attempt)])
            )
            .is_err());
        assert_eq!(service.published().unwrap().0, before.0);
        assert_eq!(
            service.published().unwrap().1.requests[&requests[1]].status,
            RequestStatus::Approved
        );
    }
    execute(
        &service,
        &worker,
        "replay-first",
        vec![consume(&requests[0], "same-id")],
    );
    assert_eq!(
        service.published().unwrap().1.assignments[&assignment].effects,
        before.1.assignments[&assignment].effects
    );
    assert_eq!(
        service.published().unwrap().1.requests[&requests[1]].status,
        RequestStatus::Approved
    );
}

#[test]
fn late_generation_is_archived_and_never_reverses_cancel_or_current_submission() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let work = create(&service, "A", BTreeSet::new());
    let (one, worker_one) = start(&service, &work, "start-one");
    execute(
        &service,
        &user(),
        "cancel",
        vec![Operation::Cancel {
            work_id: work.clone(),
        }],
    );
    let late = submit(&service, &one, &worker_one, "late-after-cancel");
    assert!(service.published().unwrap().1.submissions[&late].stale);
    assert_eq!(
        service.published().unwrap().1.tickets[&work].state,
        WorkState::Cancelled
    );
    assert!(service
        .execute(
            &user(),
            &command(
                &service,
                "unsafe-reopen",
                vec![Operation::Reopen {
                    work_id: work.clone()
                }]
            )
        )
        .is_err());
    execute(
        &service,
        &runtime(),
        "stopped",
        vec![Operation::ConfirmStopped {
            assignment_id: one.clone(),
            effects_reconciled: true,
        }],
    );
    execute(
        &service,
        &user(),
        "reopen",
        vec![Operation::Reopen {
            work_id: work.clone(),
        }],
    );
    let (two, worker_two) = start(&service, &work, "start-two");
    let current = submit(&service, &two, &worker_two, "submit-two");
    let stale = submit(&service, &one, &worker_one, "late-one");
    let snapshot = service.published().unwrap().1;
    assert!(snapshot.submissions[&stale].stale);
    assert_eq!(snapshot.tickets[&work].current_submission, Some(current));
    assert_eq!(snapshot.tickets[&work].generation, 2);
}

#[test]
fn submitted_does_not_unlock_dependency_and_revoked_inputs_require_review() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let a = create(&service, "A", BTreeSet::new());
    let b = create(&service, "B", BTreeSet::from([a.clone()]));
    let (id, worker) = start(&service, &a, "start-A");
    let submission = submit(&service, &id, &worker, "submit-A");
    assert!(matches!(
        service.execute(
            &supervisor(),
            &command(
                &service,
                "too-early",
                vec![Operation::Start {
                    work_id: b.clone(),
                    temp_id: "b".into(),
                    workspace: None
                }]
            )
        ),
        Err(Error::ResourceBlocked(_))
    ));
    confirm_submission_stopped(&service, &submission);
    execute(
        &service,
        &user(),
        "accept-A",
        vec![Operation::Accept {
            work_id: a.clone(),
            submission_id: submission,
            evidence: vec!["reviewed".into()],
        }],
    );
    let (_, worker_b) = start(&service, &b, "start-B");
    execute(
        &service,
        &user(),
        "reopen-A",
        vec![Operation::Reopen { work_id: a }],
    );
    assert_eq!(
        service.published().unwrap().1.tickets[&b].state,
        WorkState::Blocked
    );
    assert!(service.authorize_tool(&worker_b, "Task").is_err());
}

#[test]
fn second_writer_corruption_and_backup_fail_closed() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("authority");
    let service = TicketService::open(&store, binding()).unwrap();
    assert!(matches!(
        TicketService::open(&store, binding()),
        Err(Error::AuthorityUnavailable(_))
    ));
    create(&service, "A", BTreeSet::new());
    let head = service.export(dir.path().join("backup")).unwrap();
    let backup = TicketService::open(dir.path().join("backup"), binding()).unwrap();
    assert!(matches!(backup.health(), Health::ReadOnly { .. }));
    assert_eq!(backup.published().unwrap().0, head);
    assert!(backup
        .execute(&supervisor(), &command(&backup, "write-backup", vec![]))
        .is_err());
    drop(service);
    std::fs::write(store.join("HEAD"), b"../../escape").unwrap();
    let corrupt = TicketService::open(&store, binding()).unwrap();
    assert!(matches!(corrupt.health(), Health::ReadOnly { .. }));
    assert!(corrupt.published().is_err());
}

#[test]
fn after_head_rename_failure_is_readonly_until_restart_and_receipt_survives() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let request = command(
        &service,
        "published",
        vec![Operation::Create {
            temp_id: "A".into(),
            kind: TicketKind::Work,
            parent: None,
            contract: contract("A"),
            depends_on: BTreeSet::new(),
        }],
    );
    let old = service.published().unwrap().0;
    service.set_publication_fault(Some(Arc::new(|point| {
        if point == FaultPoint::AfterHeadRename {
            Err(std::io::Error::other("directory flush failed"))
        } else {
            Ok(())
        }
    })));
    assert!(service.execute(&supervisor(), &request).is_err());
    assert!(matches!(service.health(), Health::ReadOnly { .. }));
    assert_eq!(service.published().unwrap().0, old);
    drop(service);
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let receipt = service.execute(&supervisor(), &request).unwrap();
    assert_eq!(service.published().unwrap().1.tickets.len(), 1);
    assert_eq!(receipt.ids.len(), 1);
}

#[cfg(unix)]
#[test]
fn injected_enospc_and_eacces_preserve_receipts_and_fence_uncertain_publication() {
    use std::sync::atomic::AtomicBool;
    let dir = tempfile::tempdir().unwrap();
    // macOS and Linux errno values; no real volume fill or chmod is performed.
    for errno in [28, 13] {
        for (index, point) in [
            FaultPoint::BeforeWrite,
            FaultPoint::BeforeFileSync,
            FaultPoint::BeforeHeadRename,
            FaultPoint::AfterHeadRename,
            FaultPoint::BeforeDirectorySync,
        ]
        .into_iter()
        .enumerate()
        {
            let root = dir.path().join(format!("errno-{errno}-{index}"));
            let service = TicketService::open(&root, binding()).unwrap();
            let request = command(
                &service,
                "create-errno",
                vec![Operation::Create {
                    temp_id: "work".into(),
                    kind: TicketKind::Work,
                    parent: None,
                    contract: contract("Errno recovery"),
                    depends_on: BTreeSet::new(),
                }],
            );
            let old = service.published().unwrap().0;
            let renamed = Arc::new(AtomicBool::new(false));
            let renamed_at_hook = renamed.clone();
            service.set_publication_fault(Some(Arc::new(move |observed| {
                if observed == FaultPoint::AfterHeadRename {
                    renamed_at_hook.store(true, Ordering::SeqCst);
                }
                // Exercise the HEAD's directory flush, not an earlier object's.
                if observed == point
                    && (point != FaultPoint::BeforeDirectorySync
                        || renamed_at_hook.load(Ordering::SeqCst))
                {
                    Err(std::io::Error::from_raw_os_error(errno))
                } else {
                    Ok(())
                }
            })));
            let failure = service.execute(&supervisor(), &request).unwrap_err();
            assert!(matches!(failure, Error::Io(ref error) if error.raw_os_error() == Some(errno)));
            assert_eq!(service.published().unwrap().0, old);
            let receipt = if renamed.load(Ordering::SeqCst) {
                assert!(matches!(service.health(), Health::ReadOnly { .. }));
                assert!(service.execute(&supervisor(), &request).is_err());
                drop(service);
                let recovered = TicketService::open(&root, binding()).unwrap();
                let persisted = recovered.published().unwrap().1.receipts["create-errno"].clone();
                assert_eq!(
                    recovered.execute(&supervisor(), &request).unwrap(),
                    persisted
                );
                persisted
            } else {
                assert_eq!(service.health(), Health::Writable);
                assert!(service.published().unwrap().1.receipts.is_empty());
                service.set_publication_fault(None);
                let receipt = service.execute(&supervisor(), &request).unwrap();
                drop(service);
                receipt
            };
            let recovered = TicketService::open(&root, binding()).unwrap();
            assert_eq!(recovered.execute(&supervisor(), &request).unwrap(), receipt);
            let snapshot = recovered.published().unwrap().1;
            assert_eq!(snapshot.tickets.len(), 1);
            assert_eq!(snapshot.receipts.len(), 1);
        }
    }
}

#[test]
fn every_publication_failure_boundary_recovers_a_complete_old_or_new_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("measure");
    let service = TicketService::open(&root, binding()).unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let trace = count.clone();
    service.set_publication_fault(Some(Arc::new(move |_| {
        trace.fetch_add(1, Ordering::SeqCst);
        Ok(())
    })));
    create(&service, "A", BTreeSet::new());
    let boundaries = count.load(Ordering::SeqCst);
    assert!(boundaries > 30);
    for fail_at in 0..boundaries {
        let root = dir.path().join(format!("fault-{fail_at}"));
        let service = TicketService::open(&root, binding()).unwrap();
        let request = command(
            &service,
            "create-A",
            vec![
                Operation::Create {
                    temp_id: "work".into(),
                    kind: TicketKind::Work,
                    parent: None,
                    contract: contract("A"),
                    depends_on: BTreeSet::new(),
                },
                Operation::Ready {
                    work_id: "work".into(),
                },
            ],
        );
        let counter = Arc::new(AtomicUsize::new(0));
        let counter2 = counter.clone();
        service.set_publication_fault(Some(Arc::new(move |_| {
            if counter2.fetch_add(1, Ordering::SeqCst) == fail_at {
                Err(std::io::Error::other(
                    "injected disk/permission/flush failure",
                ))
            } else {
                Ok(())
            }
        })));
        assert!(
            service.execute(&supervisor(), &request).is_err(),
            "boundary {fail_at}"
        );
        drop(service);
        let service = TicketService::open(&root, binding()).unwrap();
        assert_eq!(service.health(), Health::Writable, "boundary {fail_at}");
        let snapshot = service.published().unwrap().1;
        assert!(snapshot.tickets.len() <= 1);
        assert_eq!(snapshot.receipts.len(), snapshot.tickets.len());
        if !snapshot.tickets.is_empty() {
            assert_eq!(
                snapshot.tickets.values().next().unwrap().state,
                WorkState::Ready
            );
            service.execute(&supervisor(), &request).unwrap();
        }
    }
}

#[test]
fn publication_process_child() {
    let Ok(root) = std::env::var("BAMBOO_TICKET_CRASH_ROOT") else {
        return;
    };
    if std::env::var("BAMBOO_TICKET_CHILD_MODE").as_deref() == Ok("lock") {
        assert!(TicketService::open(&root, binding()).is_err());
        return;
    }
    let fail_at: usize = std::env::var("BAMBOO_TICKET_CRASH_BOUNDARY")
        .unwrap()
        .parse()
        .unwrap();
    let service = TicketService::open(&root, binding()).unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    service.set_publication_fault(Some(Arc::new(move |_| {
        if count.fetch_add(1, Ordering::SeqCst) == fail_at {
            std::process::exit(71);
        }
        Ok(())
    })));
    create(&service, "A", BTreeSet::new());
    panic!("requested crash boundary was not reached");
}

#[test]
fn actual_process_exit_at_every_publication_boundary_and_os_writer_lock() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("measure");
    let service = TicketService::open(&root, binding()).unwrap();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "publication_process_child", "--nocapture"])
        .env("BAMBOO_TICKET_CRASH_ROOT", &root)
        .env("BAMBOO_TICKET_CHILD_MODE", "lock")
        .output()
        .unwrap();
    assert!(
        child.status.success(),
        "second process did not reject writer: {}",
        String::from_utf8_lossy(&child.stderr)
    );
    let count = Arc::new(AtomicUsize::new(0));
    let trace = count.clone();
    service.set_publication_fault(Some(Arc::new(move |_| {
        trace.fetch_add(1, Ordering::SeqCst);
        Ok(())
    })));
    create(&service, "A", BTreeSet::new());
    let boundaries = count.load(Ordering::SeqCst);
    for boundary in 0..boundaries {
        let root = dir.path().join(format!("crash-{boundary}"));
        drop(TicketService::open(&root, binding()).unwrap());
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "publication_process_child", "--nocapture"])
            .env("BAMBOO_TICKET_CRASH_ROOT", &root)
            .env("BAMBOO_TICKET_CRASH_BOUNDARY", boundary.to_string())
            .output()
            .unwrap();
        assert_eq!(
            child.status.code(),
            Some(71),
            "boundary {boundary}: {}",
            String::from_utf8_lossy(&child.stderr)
        );
        let service = TicketService::open(&root, binding()).unwrap();
        assert_eq!(service.health(), Health::Writable, "boundary {boundary}");
        let snapshot = service.published().unwrap().1;
        assert!(snapshot.tickets.len() <= 1);
        assert_eq!(
            snapshot.receipts.len(),
            snapshot.tickets.len(),
            "boundary {boundary}"
        );
        if !snapshot.tickets.is_empty() {
            assert_eq!(
                snapshot.tickets.values().next().unwrap().state,
                WorkState::Ready
            );
        }
    }
    eprintln!("verified {boundaries} real process-exit publication boundaries on local filesystem");
}

#[test]
fn resources_remain_claimed_after_submission_until_runtime_confirms_stopped() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path().join("store"), binding()).unwrap();
    let worktree = dir.path().join("worktree");
    std::fs::create_dir(&worktree).unwrap();
    let canonical = worktree
        .canonicalize()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let workspace = ExecutionWorkspace {
        repo: "fixture-repo".into(),
        base_commit: "a".repeat(40),
        branch: "fixture".into(),
        worktree: canonical.clone(),
        write_roots: vec![canonical.clone()],
        claims: BTreeSet::from([format!("worktree:{canonical}")]),
    };
    let a = create(&service, "A", BTreeSet::new());
    let b = create(&service, "B", BTreeSet::new());
    let first = execute(
        &service,
        &supervisor(),
        "claim",
        vec![Operation::Start {
            work_id: a,
            temp_id: "assignment".into(),
            workspace: Some(workspace.clone()),
        }],
    )
    .ids["assignment"]
        .clone();
    assert!(matches!(
        service.execute(
            &supervisor(),
            &command(
                &service,
                "contend",
                vec![Operation::Start {
                    work_id: b.clone(),
                    temp_id: "assignment".into(),
                    workspace: Some(workspace.clone())
                }]
            )
        ),
        Err(Error::ResourceBlocked(_))
    ));
    execute(
        &service,
        &user(),
        "cancel",
        vec![Operation::Cancel {
            work_id: service.published().unwrap().1.assignments[&first]
                .work_id
                .clone(),
        }],
    );
    execute(
        &service,
        &runtime(),
        "confirm-stopped",
        vec![Operation::ConfirmStopped {
            assignment_id: first,
            effects_reconciled: true,
        }],
    );
    execute(
        &service,
        &supervisor(),
        "claim-again",
        vec![Operation::Start {
            work_id: b,
            temp_id: "assignment".into(),
            workspace: Some(workspace),
        }],
    );
}

#[test]
fn stopped_attempt_cannot_execute_tools_but_retains_successful_submission_state() {
    let root = tempfile::tempdir().unwrap();
    let service = TicketService::open(root.path(), binding()).unwrap();
    let work = create(&service, "A", BTreeSet::new());
    let (id, worker) = start(&service, &work, "start-A");
    let receipt = service.published().unwrap().1.assignments[&id]
        .runtime
        .clone()
        .unwrap();
    let stop = command(
        &service,
        "stop-A",
        vec![Operation::RuntimeStopped {
            assignment_id: id.clone(),
            receipt: receipt.clone(),
            completed: true,
        }],
    );
    assert!(matches!(
        service.execute(&worker, &stop),
        Err(Error::ScopeDenied(_))
    ));
    let mut wrong = receipt.clone();
    wrong.run_id = "forged-run".into();
    assert!(matches!(
        service.execute(
            &runtime(),
            &command(
                &service,
                "wrong-stop",
                vec![Operation::RuntimeStopped {
                    assignment_id: id.clone(),
                    receipt: wrong,
                    completed: true
                }]
            )
        ),
        Err(Error::ScopeDenied(_))
    ));
    service.execute(&runtime(), &stop).unwrap();
    assert!(service.authorize_tool(&worker, "Task").is_err());
    let result = submit(&service, &id, &worker, "submit-stopped");
    let snapshot = service.published().unwrap().1;
    assert!(!snapshot.submissions[&result].stale);
    assert_eq!(snapshot.tickets[&work].state, WorkState::Submitted);
    execute(
        &service,
        &runtime(),
        "confirm-stopped",
        vec![Operation::ConfirmStopped {
            assignment_id: id.clone(),
            effects_reconciled: true,
        }],
    );
    assert_eq!(
        service.published().unwrap().1.assignments[&id].state,
        AssignmentState::Submitted
    );
}

#[test]
fn completion_reconciliation_requires_stopped_exact_current_attempt() {
    let root = tempfile::tempdir().unwrap();
    let service = TicketService::open(root.path(), binding()).unwrap();
    let work = create(&service, "A", BTreeSet::new());
    let (id, _) = start(&service, &work, "start-A");
    let receipt = service.published().unwrap().1.assignments[&id]
        .runtime
        .clone()
        .unwrap();
    let op = Operation::ReconcileCompleted {
        assignment_id: id.clone(),
        receipt: receipt.clone(),
    };
    assert!(service
        .execute(&runtime(), &command(&service, "no-stop", vec![op.clone()]))
        .is_err());
    execute(
        &service,
        &runtime(),
        "stop",
        vec![Operation::RuntimeStopped {
            assignment_id: id.clone(),
            receipt: receipt.clone(),
            completed: true,
        }],
    );
    let epoch = service.published().unwrap().1.authority_epoch;
    drop(service);
    let service = TicketService::open(root.path(), binding()).unwrap();
    assert!(service.published().unwrap().1.authority_epoch > epoch);
    assert_eq!(
        service.published().unwrap().1.tickets[&work].state,
        WorkState::Blocked
    );
    execute(&service, &runtime(), "reconcile", vec![op.clone()]);
    let snapshot = service.published().unwrap().1;
    assert!(snapshot.assignments[&id].process_stopped);
    assert_eq!(
        snapshot.assignments[&id].authority_epoch,
        snapshot.authority_epoch
    );
    execute(
        &service,
        &supervisor(),
        "cancel",
        vec![Operation::Cancel {
            work_id: work.clone(),
        }],
    );
    assert!(service
        .execute(
            &runtime(),
            &command(&service, "cancelled-reconcile", vec![op])
        )
        .is_err());
    assert_eq!(
        service.published().unwrap().1.tickets[&work].state,
        WorkState::Cancelled
    );
}

#[test]
fn stopped_process_does_not_release_an_unknown_external_effect() {
    let root = tempfile::tempdir().unwrap();
    let service = TicketService::open(root.path(), binding()).unwrap();
    let work = create(&service, "A", BTreeSet::new());
    let (id, worker) = start(&service, &work, "start-A");
    let action = Action {
        kind: "payment".into(),
        target: "A".into(),
        data_hash: content_hash(b"data"),
        amount: Some("10 CNY".into()),
        permissions: BTreeSet::new(),
        risk: "fixture".into(),
    };
    let fingerprint = content_hash(&canonical_bytes(&action).unwrap());
    let request = execute(
        &service,
        &worker,
        "ask",
        vec![Operation::Ask {
            work_id: work,
            temp_id: "request".into(),
            prompt: "Approve exact action?".into(),
            action: Some(action),
        }],
    )
    .ids["request"]
        .clone();
    execute(
        &service,
        &user(),
        "approve",
        vec![Operation::DecideApproval {
            request_id: request.clone(),
            prompt_revision: 1,
            fingerprint: fingerprint.clone(),
            approve: true,
        }],
    );
    execute(
        &service,
        &worker,
        "consume",
        vec![Operation::ConsumeApproval {
            request_id: request,
            fingerprint: fingerprint.clone(),
            attempt_id: "attempt".into(),
        }],
    );
    execute(
        &service,
        &worker,
        "effect-started",
        vec![Operation::RecordEffect {
            assignment_id: id.clone(),
            attempt_id: "attempt".into(),
            effect: Effect {
                action_fingerprint: fingerprint,
                state: EffectState::Started,
                provider_receipt: None,
                artifact: None,
                file_intent: None,
            },
        }],
    );
    let receipt = service.published().unwrap().1.assignments[&id]
        .runtime
        .clone()
        .unwrap();
    execute(
        &service,
        &runtime(),
        "stopped",
        vec![Operation::RuntimeStopped {
            assignment_id: id.clone(),
            receipt: receipt.clone(),
            completed: true,
        }],
    );
    let snapshot = service.published().unwrap().1;
    assert!(snapshot.assignments[&id].process_stopped);
    assert_eq!(
        snapshot.assignments[&id].state,
        AssignmentState::OutcomeUnknown
    );
    assert!(matches!(
        service.execute(
            &user(),
            &command(
                &service,
                "unsafe-retry",
                vec![Operation::Reopen {
                    work_id: snapshot.assignments[&id].work_id.clone(),
                }]
            )
        ),
        Err(Error::ResourceBlocked(_))
    ));
    assert!(service
        .execute(
            &runtime(),
            &command(
                &service,
                "release",
                vec![Operation::ConfirmStopped {
                    assignment_id: id.clone(),
                    effects_reconciled: true,
                }]
            )
        )
        .is_err());
    assert!(service
        .execute(
            &runtime(),
            &command(
                &service,
                "reconcile",
                vec![Operation::ReconcileCompleted {
                    assignment_id: id,
                    receipt,
                }]
            )
        )
        .is_err());
}

#[test]
fn explicit_import_is_idempotent_and_legacy_completed_never_becomes_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let source = ImportSource {
        session_id: "old-session".into(),
        task_id: "old-task".into(),
        snapshot_hash: content_hash(b"old snapshot"),
        original_state: "completed".into(),
        artifact: None,
    };
    let op = Operation::Import {
        temp_id: "import".into(),
        contract: contract("old task"),
        source,
    };
    let first = execute(&service, &user(), "import-one", vec![op.clone()]);
    let second = execute(&service, &user(), "import-two", vec![op]);
    assert_eq!(first.ids, second.ids);
    let snapshot = service.published().unwrap().1;
    assert_eq!(snapshot.tickets.len(), 1);
    assert_eq!(
        snapshot.tickets[&first.ids["import"]].state,
        WorkState::Blocked
    );
    assert!(snapshot.tickets[&first.ids["import"]]
        .accepted_submission
        .is_none());
}

#[test]
fn goal_requires_its_own_acceptance_evidence() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let goal = execute(
        &service,
        &supervisor(),
        "goal",
        vec![Operation::Create {
            temp_id: "goal".into(),
            kind: TicketKind::Goal,
            parent: None,
            contract: contract("Goal"),
            depends_on: BTreeSet::new(),
        }],
    )
    .ids["goal"]
        .clone();
    assert!(service
        .execute(
            &user(),
            &command(
                &service,
                "no-goal-evidence",
                vec![Operation::AcceptGoal {
                    goal_id: goal.clone(),
                    evidence: vec![]
                }]
            )
        )
        .is_err());
    assert_eq!(
        service.published().unwrap().1.tickets[&goal].state,
        WorkState::Draft
    );
    execute(
        &service,
        &user(),
        "goal-reviewed",
        vec![Operation::AcceptGoal {
            goal_id: goal.clone(),
            evidence: vec!["Separate Goal criteria reviewed".into()],
        }],
    );
    assert_eq!(
        service.published().unwrap().1.tickets[&goal].state,
        WorkState::Accepted
    );
    let parent = execute(
        &service,
        &user(),
        "parent-goal",
        vec![
            Operation::Create {
                temp_id: "parent".into(),
                kind: TicketKind::Goal,
                parent: None,
                contract: contract("Parent"),
                depends_on: BTreeSet::new(),
            },
            Operation::Create {
                temp_id: "child".into(),
                kind: TicketKind::Goal,
                parent: Some("parent".into()),
                contract: contract("Child"),
                depends_on: BTreeSet::new(),
            },
        ],
    );
    execute(
        &service,
        &user(),
        "accept-child-goal",
        vec![Operation::AcceptGoal {
            goal_id: parent.ids["child"].clone(),
            evidence: vec!["Child reviewed".into()],
        }],
    );
    execute(
        &service,
        &user(),
        "accept-parent-goal",
        vec![Operation::AcceptGoal {
            goal_id: parent.ids["parent"].clone(),
            evidence: vec!["Parent reviewed independently".into()],
        }],
    );
    let accepted = service.published().unwrap().1;
    assert!(accepted.objective_complete(&parent.ids["parent"]));
    assert!(accepted.outcome(&parent.ids["child"]).is_none());
    let mut incomplete = accepted.clone();
    incomplete
        .tickets
        .get_mut(&parent.ids["child"])
        .unwrap()
        .state = WorkState::Draft;
    assert!(!incomplete.objective_complete(&parent.ids["parent"]));
    assert!(incomplete.objective_complete(&goal));
    execute(
        &service,
        &user(),
        "reopen-child-goal",
        vec![Operation::Reopen {
            work_id: parent.ids["child"].clone(),
        }],
    );
    assert_eq!(
        service.published().unwrap().1.tickets[&parent.ids["parent"]].state,
        WorkState::Blocked
    );
}

#[test]
fn pause_stays_blocked_after_owned_stop_and_resumes_only_explicitly() {
    let root = tempfile::tempdir().unwrap();
    let service = TicketService::open(root.path(), binding()).unwrap();
    let work = create(&service, "pause", BTreeSet::new());
    let (old, worker) = start(&service, &work, "start-pause");
    let receipt = service.published().unwrap().1.assignments[&old]
        .runtime
        .clone()
        .unwrap();
    execute(
        &service,
        &user(),
        "pause",
        vec![Operation::Pause {
            work_id: work.clone(),
            reason: "User postponed this work".into(),
        }],
    );
    assert!(service.authorize_tool(&worker, "Task").is_err());
    assert!(matches!(
        service.execute(
            &user(),
            &command(
                &service,
                "too-early",
                vec![Operation::Reopen {
                    work_id: work.clone()
                }]
            )
        ),
        Err(Error::ResourceBlocked(_))
    ));
    assert!(service
        .execute(
            &user(),
            &command(
                &service,
                "too-early-ready",
                vec![Operation::Ready {
                    work_id: work.clone()
                }]
            )
        )
        .is_err());
    execute(
        &service,
        &runtime(),
        "owned-stop",
        vec![Operation::RuntimeStopped {
            assignment_id: old.clone(),
            receipt,
            completed: false,
        }],
    );
    let state = service.published().unwrap().1;
    assert!(state.tickets[&work].paused);
    assert_eq!(state.tickets[&work].state, WorkState::Blocked);
    assert!(state.tickets[&work].active_assignment.is_none());
    drop(service);
    let service = TicketService::open(root.path(), binding()).unwrap();
    assert!(service.published().unwrap().1.tickets[&work].paused);
    execute(
        &service,
        &user(),
        "resume",
        vec![Operation::Ready {
            work_id: work.clone(),
        }],
    );
    let next = execute(
        &service,
        &user(),
        "fresh-start",
        vec![Operation::Start {
            work_id: work.clone(),
            temp_id: "next".into(),
            workspace: None,
        }],
    )
    .ids["next"]
        .clone();
    let late = submit(&service, &old, &worker, "late-old");
    let state = service.published().unwrap().1;
    assert_eq!(state.assignments[&next].generation, 2);
    assert!(state.submissions[&late].stale);
    assert_eq!(
        state.tickets[&work].active_assignment.as_deref(),
        Some(next.as_str())
    );
    assert!(state.tickets[&work].current_submission.is_none());
}

#[test]
fn explicit_retry_after_owned_failed_stop_creates_fresh_generation() {
    let root = tempfile::tempdir().unwrap();
    let service = TicketService::open(root.path(), binding()).unwrap();
    let work = create(&service, "retry", BTreeSet::new());
    let (old, _) = start(&service, &work, "start-retry");
    let receipt = service.published().unwrap().1.assignments[&old]
        .runtime
        .clone()
        .unwrap();
    execute(
        &service,
        &runtime(),
        "failed-stop",
        vec![Operation::RuntimeStopped {
            assignment_id: old,
            receipt,
            completed: false,
        }],
    );
    execute(
        &service,
        &user(),
        "explicit-retry",
        vec![Operation::Reopen {
            work_id: work.clone(),
        }],
    );
    let (next, _) = start(&service, &work, "next-retry");
    assert_eq!(
        service.published().unwrap().1.assignments[&next].generation,
        2
    );
}

#[test]
fn question_answer_before_owned_stop_stays_blocked_and_fresh_context_has_only_own_answer() {
    let root = tempfile::tempdir().unwrap();
    let service = TicketService::open(root.path(), binding()).unwrap();
    let work = create(&service, "question-yield", BTreeSet::new());
    let (old, worker) = start(&service, &work, "question-start");
    let packet = service.child_context_packet(&worker, &old, 65536).unwrap();
    let ops = vec![
        Operation::Ask {
            work_id: work.clone(),
            temp_id: "question".into(),
            prompt: "Own question".into(),
            action: None,
        },
        Operation::YieldForInput {
            assignment_id: old.clone(),
            request_id: "question".into(),
            packet_hash: content_hash(&canonical_bytes(&packet).unwrap()),
        },
    ];
    let held = command(&service, "question-yield", ops);
    let receipt = service.execute(&worker, &held).unwrap();
    let question = receipt.ids["question"].clone();
    assert_eq!(service.execute(&worker, &held).unwrap(), receipt);
    assert!(service.authorize_tool(&worker, "Task").is_err());
    assert!(service.execute(&user(), &held).is_err());
    execute(
        &service,
        &user(),
        "answer-first",
        vec![Operation::Answer {
            request_id: question.clone(),
            prompt_revision: 1,
            answer: "Own exact answer".into(),
        }],
    );
    assert_eq!(
        service.published().unwrap().1.tickets[&work].state,
        WorkState::Blocked
    );
    assert!(service
        .execute(
            &user(),
            &command(
                &service,
                "premature-reopen",
                vec![Operation::Reopen {
                    work_id: work.clone()
                }]
            )
        )
        .is_err());
    let runtime_receipt = service.published().unwrap().1.assignments[&old]
        .runtime
        .clone()
        .unwrap();
    execute(
        &service,
        &runtime(),
        "question-owned-stop",
        vec![Operation::RuntimeStopped {
            assignment_id: old,
            receipt: runtime_receipt,
            completed: true,
        }],
    );
    assert_eq!(
        service.published().unwrap().1.tickets[&work].state,
        WorkState::Ready
    );
    let (next, next_worker) = start(&service, &work, "question-fresh-start");
    let packet = service
        .child_context_packet(&next_worker, &next, 65536)
        .unwrap();
    assert_eq!(packet.answers.len(), 1);
    assert_eq!(packet.answers[0].request_id, question);
    assert_eq!(packet.answers[0].generation, 1);
    assert_eq!(packet.answers[0].answer, "Own exact answer");
    assert_eq!(packet.generation, 2);
    assert!(service.published().unwrap().1.assignments[&next]
        .plan
        .steps
        .is_empty());
}

#[test]
fn restart_quarantines_unstopped_question_and_keeps_request_for_reconciliation() {
    let root = tempfile::tempdir().unwrap();
    let service = TicketService::open(root.path(), binding()).unwrap();
    let work = create(&service, "unstopped-question", BTreeSet::new());
    let (assignment, worker) = start(&service, &work, "unstopped-start");
    let packet = service
        .child_context_packet(&worker, &assignment, 65536)
        .unwrap();
    let receipt = execute(
        &service,
        &worker,
        "unstopped-question",
        vec![
            Operation::Ask {
                work_id: work.clone(),
                temp_id: "q".into(),
                prompt: "Own question".into(),
                action: None,
            },
            Operation::YieldForInput {
                assignment_id: assignment.clone(),
                request_id: "q".into(),
                packet_hash: content_hash(&canonical_bytes(&packet).unwrap()),
            },
        ],
    );
    drop(service);
    let service = TicketService::open(root.path(), binding()).unwrap();
    let state = service.published().unwrap().1;
    assert_eq!(
        state.assignments[&assignment].state,
        AssignmentState::OutcomeUnknown
    );
    assert_eq!(
        state.requests[&receipt.ids["q"]].status,
        RequestStatus::Open
    );
    assert!(service
        .execute(
            &user(),
            &command(
                &service,
                "unknown-reopen",
                vec![Operation::Reopen { work_id: work }]
            )
        )
        .is_err());
}

#[test]
fn scope_expansion_and_cross_tree_revocation_require_fresh_goal_review() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let a = create(&service, "A", BTreeSet::new());
    let (id, worker) = start(&service, &a, "start-A");
    let submission = submit(&service, &id, &worker, "submit-A");
    confirm_submission_stopped(&service, &submission);
    execute(
        &service,
        &user(),
        "accept-A",
        vec![Operation::Accept {
            work_id: a.clone(),
            submission_id: submission,
            evidence: vec!["verified".into()],
        }],
    );
    let goal = execute(
        &service,
        &user(),
        "goal",
        vec![Operation::Create {
            temp_id: "g".into(),
            kind: TicketKind::Goal,
            parent: None,
            contract: contract("parent"),
            depends_on: BTreeSet::new(),
        }],
    )
    .ids["g"]
        .clone();
    let review = || Operation::AcceptGoal {
        goal_id: goal.clone(),
        evidence: vec!["checked".into()],
    };
    execute(&service, &user(), "first-review", vec![review()]);
    let b = execute(
        &service,
        &user(),
        "add-child",
        vec![
            Operation::Create {
                temp_id: "b".into(),
                kind: TicketKind::Work,
                parent: Some(goal.clone()),
                contract: contract("B"),
                depends_on: BTreeSet::from([a.clone()]),
            },
            Operation::Ready {
                work_id: "b".into(),
            },
        ],
    )
    .ids["b"]
        .clone();
    assert_eq!(
        service.published().unwrap().1.tickets[&goal].state,
        WorkState::Blocked
    );
    let (id, worker) = start(&service, &b, "start-B");
    let submission = submit(&service, &id, &worker, "submit-B");
    confirm_submission_stopped(&service, &submission);
    execute(
        &service,
        &user(),
        "accept-B",
        vec![Operation::Accept {
            work_id: b,
            submission_id: submission,
            evidence: vec!["verified".into()],
        }],
    );
    assert!(!service.published().unwrap().1.objective_complete(&goal));
    execute(&service, &user(), "second-review", vec![review()]);
    assert!(service.published().unwrap().1.objective_complete(&goal));
    assert!(service.published().unwrap().1.tickets[&goal]
        .blocked
        .is_none());
    execute(
        &service,
        &user(),
        "revoke",
        vec![Operation::Reopen { work_id: a }],
    );
    assert_eq!(
        service.published().unwrap().1.tickets[&goal].state,
        WorkState::Blocked
    );
    assert!(service
        .execute(&user(), &command(&service, "too-early", vec![review()]))
        .is_err());
}

#[test]
fn invalid_parent_during_scope_expansion_cannot_hang_the_writer() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    for parent in ["missing", "self"] {
        let cmd = command(
            &service,
            parent,
            vec![Operation::Create {
                temp_id: "self".into(),
                kind: TicketKind::Goal,
                parent: Some(parent.into()),
                contract: contract("invalid"),
                depends_on: BTreeSet::new(),
            }],
        );
        assert!(service.execute(&user(), &cmd).is_err());
    }
    assert!(service.published().unwrap().1.tickets.is_empty());
}

#[test]
fn late_stop_updates_only_the_old_attempt_after_restart_of_work() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let work = create(&service, "late-runtime-stop", BTreeSet::new());
    let (old, _) = start(&service, &work, "start-old");
    let receipt = service.published().unwrap().1.assignments[&old]
        .runtime
        .clone()
        .unwrap();
    let stop = Operation::RuntimeStopped {
        assignment_id: old.clone(),
        receipt,
        completed: false,
    };
    execute(&service, &runtime(), "first-stop", vec![stop.clone()]);
    execute(
        &service,
        &user(),
        "retry",
        vec![Operation::Reopen {
            work_id: work.clone(),
        }],
    );
    let (next, _) = start(&service, &work, "start-next");
    let before = service.published().unwrap().1;
    // The runtime can report a late stop with a different idempotency key.
    execute(&service, &runtime(), "late-stop", vec![stop]);
    let after = service.published().unwrap().1;
    assert_eq!(
        canonical_bytes(&after.tickets[&work]).unwrap(),
        canonical_bytes(&before.tickets[&work]).unwrap()
    );
    assert_eq!(
        canonical_bytes(&after.assignments[&next]).unwrap(),
        canonical_bytes(&before.assignments[&next]).unwrap()
    );
    assert_eq!(after.assignments[&old].updated_seq, after.seq);
    assert_eq!(
        after.assignments[&old].record_revision,
        before.assignments[&old].record_revision + 1
    );
}

#[test]
fn stopped_question_waits_for_every_open_request_before_resuming() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let work = create(&service, "wait-for-all", BTreeSet::new());
    let (id, worker) = start(&service, &work, "start-waiting");
    let ask = |name: &str| Operation::Ask {
        work_id: work.clone(),
        temp_id: name.into(),
        prompt: name.into(),
        action: None,
    };
    let packet = service.child_context_packet(&worker, &id, 65536).unwrap();
    let questions = execute(
        &service,
        &worker,
        "questions",
        vec![
            ask("first"),
            ask("second"),
            Operation::YieldForInput {
                assignment_id: id.clone(),
                request_id: "first".into(),
                packet_hash: content_hash(&canonical_bytes(&packet).unwrap()),
            },
        ],
    );
    let receipt = service.published().unwrap().1.assignments[&id]
        .runtime
        .clone()
        .unwrap();
    execute(
        &service,
        &runtime(),
        "stop",
        vec![Operation::RuntimeStopped {
            assignment_id: id,
            receipt,
            completed: true,
        }],
    );
    let stopped = service.published().unwrap().1;
    assert!(stopped.tickets[&work].active_assignment.is_none());
    assert_eq!(stopped.tickets[&work].state, WorkState::Blocked);

    for (name, expected) in [("first", WorkState::Blocked), ("second", WorkState::Ready)] {
        execute(
            &service,
            &user(),
            name,
            vec![Operation::Answer {
                request_id: questions.ids[name].clone(),
                prompt_revision: 1,
                answer: name.into(),
            }],
        );
        let snapshot = service.published().unwrap().1;
        assert_eq!(snapshot.tickets[&work].state, expected);
        assert_eq!(
            snapshot.tickets[&work].blocked.is_some(),
            expected == WorkState::Blocked
        );
    }
}
