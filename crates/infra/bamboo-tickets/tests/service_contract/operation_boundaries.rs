use super::*;

#[test]
fn only_the_owner_can_resolve_the_current_brief() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let brief = DraftBrief {
        source_session_id: "source".into(),
        facts: vec![],
        decisions: vec![],
        open_questions: vec!["When?".into(), "Where?".into()],
        required_files: BTreeSet::new(),
        sources: vec![DraftSource {
            message_id: "source-message".into(),
            content_sha256: content_hash(b"source"),
        }],
    };
    let created = execute(
        &service,
        &supervisor(),
        "brief",
        vec![
            Operation::create_work("work".into(), contract("Clarify")),
            Operation::AssociateProject {
                ticket_id: "work".into(),
                project_id: bamboo_domain::ProjectId::parse("project-a").unwrap(),
            },
            Operation::SetDraftBrief {
                work_id: "work".into(),
                brief,
            },
        ],
    );
    let work = &created.ids["work"];
    let before = service.published().unwrap().1;
    let revision = before.tickets[work].record_revision;
    let clarify = |expected_record_revision| Operation::ResolveDraftQuestions {
        work_id: work.clone(),
        expected_record_revision,
        resolution: "  Tomorrow at home.  ".into(),
    };
    let valid = command(&service, "clarify", vec![clarify(revision)]);
    assert!(matches!(
        service.execute(&supervisor(), &valid),
        Err(Error::ScopeDenied(_))
    ));
    assert!(matches!(
        service.execute(
            &user(),
            &command(&service, "stale", vec![clarify(revision - 1)])
        ),
        Err(Error::RevisionConflict)
    ));
    assert_eq!(service.published().unwrap().1.seq, before.seq);
    service.execute(&user(), &valid).unwrap();
    let after = service.published().unwrap().1;
    let ticket = &after.tickets[work];
    let brief = ticket.draft_brief.as_ref().unwrap();
    assert_eq!(
        brief.decisions,
        ["Owner clarified When?\nWhere?\nTomorrow at home."]
    );
    assert!(brief.open_questions.is_empty());
    assert_eq!(ticket.record_revision, revision + 1);
    assert_eq!(ticket.state, WorkState::Draft);
    assert!(ticket.active_assignment.is_none());
}

#[test]
fn legacy_attachment_replay_keeps_the_exact_supervisor_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let service = TicketService::open(dir.path(), binding()).unwrap();
    let bytes = b"legacy supervisor snapshot";
    let original = ImportSource {
        session_id: binding().supervisor_session_id,
        task_id: "_scope_attach".into(),
        snapshot_hash: content_hash(bytes),
        original_state: "frozen".into(),
        artifact: Some(service.store_artifact(&runtime(), bytes).unwrap()),
    };
    let attach = |source| Operation::AttachLegacy { source };
    for key in ["attach", "replay"] {
        execute(&service, &user(), key, vec![attach(original.clone())]);
    }
    let before = service.published().unwrap();
    let mut changed = original;
    changed.original_state = "changed".into();
    assert!(matches!(
        service.execute(
            &user(),
            &command(&service, "different", vec![attach(changed)])
        ),
        Err(Error::IdempotencyConflict)
    ));
    assert_eq!(service.published().unwrap().0, before.0);
    assert!(before.1.tickets.is_empty());
}

#[test]
fn managed_admission_requires_the_exact_frozen_input_on_every_replay() {
    use bamboo_domain::{
        Session, SessionAuthorityIdentity, SessionCallerReference, DEFAULT_SUPERVISOR_SESSION_ID,
    };
    let dir = tempfile::tempdir().unwrap();
    let incarnation_id = uuid::Uuid::new_v4();
    let scope = ScopeBinding {
        scope_id: format!("supervisor/{incarnation_id}"),
        supervisor_session_id: DEFAULT_SUPERVISOR_SESSION_ID.into(),
        binding_revision: 1,
    };
    let service = TicketService::open(dir.path(), scope.clone()).unwrap();
    let host = Authority::from_verified_host(
        scope.clone(),
        Principal::Supervisor {
            session_id: scope.supervisor_session_id.clone(),
        },
    );
    let runtime = Authority::from_verified_host(scope, Principal::Runtime);
    let mut caller =
        SessionCallerReference::from(&Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model"));
    caller.authority_identity = SessionAuthorityIdentity::Supervisor { incarnation_id };
    let root = ManagedWorkRoot {
        owner_coding_operation: None,
        correction: None,
        operation_id: uuid::Uuid::new_v4(),
        caller,
        scope_revision: 1,
        project_id: bamboo_domain::ProjectId::parse("project-a").unwrap(),
        model: bamboo_domain::ProviderModelRef::new("local", "model"),
        thinking_mode: None,
        section_id: None,
        existing: None,
    };
    let create = service
        .prepare_command(
            &host,
            "create",
            vec![
                Operation::create_work("work".into(), contract("managed")),
                Operation::Ready {
                    work_id: "work".into(),
                },
            ],
        )
        .unwrap();
    let work_id = service.execute(&host, &create).unwrap().ids["work"].clone();
    let start = service
        .prepare_command(
            &host,
            "start",
            vec![Operation::Start {
                work_id,
                temp_id: "a".into(),
                workspace: None,
            }],
        )
        .unwrap();
    let mut unauthorized = root.clone();
    unauthorized.correction = Some(PullRequestCorrection {
        repository: "team/app".into(),
        base: "dev".into(),
        pull_request: 42,
    });
    assert!(matches!(
        service.dispatch_managed_work(&host, &start, &|_| Ok(unauthorized.clone()), &|_| Ok(())),
        Err(Error::ScopeDenied(_))
    ));
    assert!(service.published().unwrap().1.assignments.is_empty());
    let selected = service
        .dispatch_managed_work(&host, &start, &|_| Ok(root.clone()), &|_| Ok(()))
        .unwrap();
    let id = &selected.ids["a"];
    let snapshot = service.published().unwrap().1;
    let intent = &snapshot.intents[&snapshot.assignments[id].dispatch_key];
    let session_id = root.session_id().unwrap();
    let receipt = RuntimeReceipt {
        session_id: session_id.clone(),
        dispatch_key: intent.dispatch_key.clone(),
        spec_hash: intent.spec_hash.clone(),
        run_id: "run".into(),
    };
    let admission = bamboo_domain::ManagedRootAdmission {
        target_session_id: session_id.clone(),
        target_created_at: chrono::Utc::now(),
        run_id: receipt.run_id.clone(),
        input: bamboo_domain::ObserverSupervisedRootInput {
            receipt_id: root.input_id(&session_id).unwrap(),
            generation: 1,
            operation_id: bamboo_domain::SessionMessageId::parse(root.operation_id.to_string())
                .unwrap(),
        },
    };
    let admit = |key: &str, op| {
        service.execute(
            &runtime,
            &service.prepare_command(&runtime, key, vec![op]).unwrap(),
        )
    };
    let managed = |admission| Operation::ManagedAdmitted {
        assignment_id: id.clone(),
        receipt: receipt.clone(),
        admission,
    };
    assert!(admit(
        "unmanaged",
        Operation::Admitted {
            assignment_id: id.clone(),
            receipt: receipt.clone()
        }
    )
    .is_err());
    admit("managed", managed(admission.clone())).unwrap();
    admit("replay", managed(admission.clone())).unwrap();
    let before = service.published().unwrap();
    let mut changed = admission;
    changed.input.generation += 1;
    assert!(matches!(
        admit("changed", managed(changed)),
        Err(Error::IdempotencyConflict)
    ));
    assert_eq!(service.published().unwrap().0, before.0);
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
