#![cfg(unix)]
use bamboo_tickets::*;
use std::{collections::BTreeSet, fs, path::Path};
#[path = "workspace_files/read_pages.rs"]
mod read_pages;

struct Fixture {
    _temp: tempfile::TempDir,
    service: TicketService,
    worker: Authority,
    assignment: String,
    workspace: ExecutionWorkspace,
}
fn execute(
    s: &TicketService,
    who: &Authority,
    id: &str,
    ops: Vec<Operation>,
) -> Result<OperationReceipt> {
    let c = s.prepare_command(who, id, ops)?;
    s.execute(who, &c)
}
fn fixture() -> Fixture {
    fixture_with_workspace("worker", &[])
}

fn output_guard_fixture() -> (Fixture, Authority, ExecutionWorkspace, String) {
    let f = fixture();
    let root = f._temp.path().join("declared-outputs");
    fs::create_dir(&root).unwrap();
    let root = root.canonicalize().unwrap().to_string_lossy().into_owned();
    let workspace = ExecutionWorkspace {
        worktree: root.clone(),
        write_roots: vec![root.clone()],
        claims: BTreeSet::from([format!("worktree:{root}")]),
        ..f.workspace.clone()
    };
    let binding = f.service.published().unwrap().1.binding;
    let owner = Authority::from_verified_host(
        binding,
        Principal::User {
            user_id: "owner".into(),
        },
    );
    let requirement = serde_json::from_value(serde_json::json!({
        "op": "set_artifact_verification",
        "work_id": "output-work",
        "expected_sha256": content_hash(b"verified report"),
        "required_new_files": ["ledger.py"]
    }))
    .unwrap();
    let created = execute(
        &f.service,
        &owner,
        "create-guarded-work",
        vec![
            Operation::Create {
                temp_id: "output-work".into(),
                kind: TicketKind::Work,
                parent: None,
                depends_on: BTreeSet::new(),
                contract: Contract {
                    title: "Managed output".into(),
                    objective: "Create ledger.py and report the result".into(),
                    constraints: vec![],
                    acceptance: vec!["Managed code and report".into()],
                    user_acceptance_required: true,
                    allowed_tools: BTreeSet::from(["Task".into(), "Write".into()]),
                },
            },
            requirement,
            Operation::Ready {
                work_id: "output-work".into(),
            },
        ],
    )
    .unwrap();
    let id = created.ids["output-work"].clone();
    (f, owner, workspace, id)
}

#[test]
fn declared_new_output_collision_refuses_dispatch_before_an_assignment_exists() {
    let (f, owner, workspace, work_id) = output_guard_fixture();
    let existing = Path::new(&workspace.worktree).join("ledger.py");
    fs::write(&existing, "keep the existing file").unwrap();
    let before = f.service.published().unwrap().0;
    let response = execute(
        &f.service,
        &owner,
        "preflight-collision",
        vec![Operation::Start {
            work_id,
            temp_id: "assignment".into(),
            workspace: Some(workspace),
        }],
    );
    assert!(
        matches!(response, Err(Error::ResourceBlocked(ref detail)) if detail.contains("ledger.py")),
        "{response:?}"
    );
    assert_eq!(f.service.published().unwrap().0, before);
    assert_eq!(
        fs::read_to_string(existing).unwrap(),
        "keep the existing file"
    );
}

#[test]
fn declared_new_outputs_reject_case_and_unicode_aliases() {
    let (f, owner, _, work_id) = output_guard_fixture();
    let before = f.service.published().unwrap().0;
    for (attempt, names) in [
        ("case", ["Result.py", "result.py"]),
        ("unicode", ["Reports/café.py", "reports/cafe\u{301}.py"]),
    ] {
        let result = execute(
            &f.service,
            &owner,
            attempt,
            vec![Operation::SetArtifactVerification {
                work_id: work_id.clone(),
                expected_sha256: None,
                required_new_files: names.map(str::to_owned).into(),
            }],
        );
        assert!(
            matches!(result, Err(Error::InvalidTransition(ref reason)) if reason.contains("distinct")),
            "{result:?}"
        );
        assert_eq!(f.service.published().unwrap().0, before);
    }
}

fn start_output_work(
    f: &Fixture,
    owner: &Authority,
    workspace: &ExecutionWorkspace,
    work_id: &str,
    attempt: &str,
) -> (Authority, Authority, String, RuntimeReceipt) {
    let assignment = execute(
        &f.service,
        owner,
        &format!("start-{attempt}"),
        vec![Operation::Start {
            work_id: work_id.into(),
            temp_id: "assignment".into(),
            workspace: Some(workspace.clone()),
        }],
    )
    .unwrap()
    .ids["assignment"]
        .clone();
    let snapshot = f.service.published().unwrap().1;
    let source = &snapshot.assignments[&assignment];
    let receipt = RuntimeReceipt {
        dispatch_key: source.dispatch_key.clone(),
        spec_hash: snapshot.intents[&source.dispatch_key].spec_hash.clone(),
        run_id: format!("run-{attempt}"),
        session_id: format!("session-{attempt}"),
    };
    let runtime = Authority::from_verified_host(snapshot.binding.clone(), Principal::Runtime);
    execute(
        &f.service,
        &runtime,
        &format!("admit-{attempt}"),
        vec![
            Operation::Admitted {
                assignment_id: assignment.clone(),
                receipt: receipt.clone(),
            },
            Operation::Running {
                assignment_id: assignment.clone(),
            },
        ],
    )
    .unwrap();
    let worker = Authority::from_verified_host(
        snapshot.binding,
        Principal::Worker {
            assignment_id: assignment.clone(),
            generation: source.generation,
            run_id: receipt.run_id.clone(),
            session_id: receipt.session_id.clone(),
        },
    );
    (worker, runtime, assignment, receipt)
}

#[test]
fn verified_report_requires_the_exact_submission_to_include_the_declared_managed_write() {
    let (f, owner, workspace, work_id) = output_guard_fixture();
    let (worker, runtime, assignment, receipt) =
        start_output_work(&f, &owner, &workspace, &work_id, "report-only");
    let report = f
        .service
        .store_artifact(&runtime, b"verified report")
        .unwrap();
    let first = execute(
        &f.service,
        &worker,
        "submit-report-only",
        vec![Operation::Submit {
            assignment_id: assignment.clone(),
            temp_id: "submission".into(),
            artifacts: vec![report.clone()],
            evidence: vec!["claimed file creation".into()],
        }],
    )
    .unwrap()
    .ids["submission"]
        .clone();
    execute(
        &f.service,
        &runtime,
        "stop-report-only",
        vec![Operation::RuntimeStopped {
            assignment_id: assignment,
            receipt,
            completed: true,
        }],
    )
    .unwrap();
    let rejected = f.service.published().unwrap().1;
    assert_eq!(rejected.tickets[&work_id].state, WorkState::Ready);
    let verification = rejected.submissions[&first]
        .artifact_verification
        .as_ref()
        .unwrap();
    assert_eq!(verification.status, ArtifactVerificationStatus::Failed);
    assert_eq!(
        verification.missing_new_files,
        BTreeSet::from(["ledger.py".into()])
    );

    let (worker, runtime, assignment, receipt) =
        start_output_work(&f, &owner, &workspace, &work_id, "verified-write");
    let task_packet = f
        .service
        .child_context_packet(&worker, &assignment, 8192)
        .unwrap();
    assert!(task_packet.result_contract.contains("ledger.py"));
    let root = Path::new(&workspace.worktree);
    let before = f.service.published().unwrap().0;
    assert!(matches!(
        f.service.workspace_file(
            &worker,
            "wrong-path",
            &write(&root.join("other.py"), "ignored", None)
        ),
        Err(Error::ScopeDenied(_))
    ));
    assert_eq!(f.service.published().unwrap().0, before);
    assert!(!root.join("other.py").exists());
    let created = f
        .service
        .workspace_file(
            &worker,
            "declared-write",
            &write(&root.join("ledger.py"), "managed code", None),
        )
        .unwrap()
        .artifact
        .unwrap();
    let second = execute(
        &f.service,
        &worker,
        "submit-verified-write",
        vec![Operation::Submit {
            assignment_id: assignment.clone(),
            temp_id: "submission".into(),
            artifacts: vec![report, created.clone()],
            evidence: vec!["managed code and report".into()],
        }],
    )
    .unwrap()
    .ids["submission"]
        .clone();
    assert_eq!(
        f.service.published().unwrap().1.submissions[&second]
            .artifact_verification
            .as_ref()
            .unwrap()
            .status,
        ArtifactVerificationStatus::Pending
    );
    execute(
        &f.service,
        &runtime,
        "stop-verified-write",
        vec![Operation::RuntimeStopped {
            assignment_id: assignment,
            receipt,
            completed: true,
        }],
    )
    .unwrap();
    let verified = f.service.published().unwrap().1;
    assert_eq!(verified.tickets[&work_id].state, WorkState::Submitted);
    let verification = verified.submissions[&second]
        .artifact_verification
        .as_ref()
        .unwrap();
    assert_eq!(verification.status, ArtifactVerificationStatus::Passed);
    assert!(verification.missing_new_files.is_empty());
    assert_eq!(
        f.service.read_artifact(&owner, &created, 1024).unwrap(),
        b"managed code"
    );
    execute(
        &f.service,
        &owner,
        "accept-verified-write",
        vec![Operation::Accept {
            work_id,
            submission_id: second,
            evidence: vec!["reviewed the exact managed file".into()],
        }],
    )
    .unwrap();
}

#[test]
fn a_file_receipt_without_the_corresponding_submission_artifact_is_insufficient() {
    let (f, owner, workspace, work_id) = output_guard_fixture();
    let (worker, runtime, assignment, receipt) =
        start_output_work(&f, &owner, &workspace, &work_id, "omitted-file");
    let root = Path::new(&workspace.worktree);
    f.service
        .workspace_file(
            &worker,
            "real-write",
            &write(&root.join("ledger.py"), "file omitted from result", None),
        )
        .unwrap();
    let report = f
        .service
        .store_artifact(&runtime, b"verified report")
        .unwrap();
    let submission = execute(
        &f.service,
        &worker,
        "submit-without-file",
        vec![Operation::Submit {
            assignment_id: assignment.clone(),
            temp_id: "submission".into(),
            artifacts: vec![report],
            evidence: vec!["only report".into()],
        }],
    )
    .unwrap()
    .ids["submission"]
        .clone();
    execute(
        &f.service,
        &runtime,
        "stop-without-file",
        vec![Operation::RuntimeStopped {
            assignment_id: assignment,
            receipt,
            completed: true,
        }],
    )
    .unwrap();
    let snapshot = f.service.published().unwrap().1;
    assert_eq!(snapshot.tickets[&work_id].state, WorkState::Ready);
    let verification = snapshot.submissions[&submission]
        .artifact_verification
        .as_ref()
        .unwrap();
    assert_eq!(verification.status, ArtifactVerificationStatus::Failed);
    assert_eq!(
        verification.missing_new_files,
        BTreeSet::from(["ledger.py".into()])
    );
    assert_eq!(
        fs::read_to_string(root.join("ledger.py")).unwrap(),
        "file omitted from result"
    );
}

#[test]
fn required_input_preflight_uses_the_worktree_read_boundary() {
    let f = fixture();
    let root = Path::new(&f.workspace.worktree);
    assert!(f
        .service
        .verify_work_input(&f.workspace, "source.md")
        .is_err());
    fs::write(root.join("source.md"), "source").unwrap();
    assert!(f
        .service
        .verify_work_input(&f.workspace, "source.md")
        .is_ok());

    let outside = f._temp.path().join("outside.md");
    fs::write(&outside, "outside the worktree").unwrap();
    std::os::unix::fs::symlink(&outside, root.join("link.md")).unwrap();
    for path in [
        "link.md",
        "../outside.md",
        ".git/config",
        ".bamboo/config.json",
    ] {
        assert!(
            f.service.verify_work_input(&f.workspace, path).is_err(),
            "{path}"
        );
    }
}

fn fixture_with_workspace(relative_worktree: &str, relative_roots: &[&str]) -> Fixture {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join(relative_worktree);
    fs::create_dir_all(&path).unwrap();
    let path = path.canonicalize().unwrap().to_string_lossy().into_owned();
    let write_roots = if relative_roots.is_empty() {
        vec![path.clone()]
    } else {
        relative_roots
            .iter()
            .map(|root| {
                let root = Path::new(&path).join(root);
                fs::create_dir_all(&root).unwrap();
                root.to_string_lossy().into_owned()
            })
            .collect()
    };
    let binding = ScopeBinding {
        scope_id: "files".into(),
        supervisor_session_id: "root".into(),
        binding_revision: 1,
    };
    let service = TicketService::open(temp.path().join("authority"), binding.clone()).unwrap();
    let host = Authority::from_verified_host(
        binding.clone(),
        Principal::Supervisor {
            session_id: "root".into(),
        },
    );
    let runtime = Authority::from_verified_host(binding.clone(), Principal::Runtime);
    let workspace = ExecutionWorkspace {
        repo: "repo".into(),
        base_commit: "a".repeat(40),
        branch: "worker".into(),
        worktree: path.clone(),
        write_roots,
        claims: BTreeSet::from([format!("worktree:{path}")]),
    };
    let r = execute(
        &service,
        &host,
        "start",
        vec![
            Operation::Create {
                temp_id: "w".into(),
                kind: TicketKind::Work,
                parent: None,
                depends_on: BTreeSet::new(),
                contract: Contract {
                    title: "code".into(),
                    objective: "bounded patch".into(),
                    constraints: vec![],
                    acceptance: vec!["code".into()],
                    user_acceptance_required: true,
                    allowed_tools: BTreeSet::from(["Task".into(), "Read".into(), "Write".into()]),
                },
            },
            Operation::Ready {
                work_id: "w".into(),
            },
            Operation::Start {
                work_id: "w".into(),
                temp_id: "a".into(),
                workspace: Some(workspace.clone()),
            },
        ],
    )
    .unwrap();
    let assignment = r.ids["a"].clone();
    let snapshot = service.published().unwrap().1;
    let a = &snapshot.assignments[&assignment];
    let receipt = RuntimeReceipt {
        dispatch_key: a.dispatch_key.clone(),
        spec_hash: snapshot.intents[&a.dispatch_key].spec_hash.clone(),
        run_id: "run".into(),
        session_id: "child".into(),
    };
    execute(
        &service,
        &runtime,
        "admit",
        vec![
            Operation::Admitted {
                assignment_id: assignment.clone(),
                receipt,
            },
            Operation::Running {
                assignment_id: assignment.clone(),
            },
        ],
    )
    .unwrap();
    let worker = Authority::from_verified_host(
        binding,
        Principal::Worker {
            assignment_id: assignment.clone(),
            generation: 1,
            run_id: "run".into(),
            session_id: "child".into(),
        },
    );
    Fixture {
        _temp: temp,
        service,
        worker,
        assignment,
        workspace,
    }
}
fn write(path: &Path, text: &str, hash: Option<String>) -> FileOperation {
    FileOperation::Write {
        file_path: path.to_string_lossy().into_owned(),
        content: text.into(),
        expected_sha256: hash,
    }
}

#[test]
fn existing_replacement_is_denied_without_effect_and_new_files_are_private() {
    use std::os::unix::fs::PermissionsExt;
    let f = fixture();
    for mode in [0o755, 0o644] {
        let path = Path::new(&f.workspace.worktree).join(format!("script-{mode}.sh"));
        fs::write(&path, "#!/bin/sh\nexit 1\n").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
        let op = write(
            &path,
            "#!/bin/sh\nexit 0\n",
            Some(content_hash(&fs::read(&path).unwrap())),
        );
        let before = f.service.published().unwrap();
        assert!(matches!(
            f.service
                .workspace_file(&f.worker, &format!("mode-{mode}"), &op),
            Err(Error::ScopeDenied(_))
        ));
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o7777,
            mode
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), "#!/bin/sh\nexit 1\n");
        assert_eq!(
            serde_json::to_value(f.service.published().unwrap()).unwrap(),
            serde_json::to_value(before).unwrap()
        );
    }
    let path = Path::new(&f.workspace.worktree).join("new.sh");
    f.service
        .workspace_file(&f.worker, "new-private", &write(&path, "private", None))
        .unwrap();
    assert_eq!(
        fs::metadata(path).unwrap().permissions().mode() & 0o7777,
        0o600
    );
}

#[test]
fn workspace_progress_uses_only_new_confirmed_artifact_receipts_in_the_window() {
    let f = fixture();
    let root = Path::new(&f.workspace.worktree);
    let snapshot = || f.service.published().unwrap().1;
    let latest = || snapshot().latest_workspace_write_progress(&f.assignment, 1, u64::MAX);
    assert_eq!(latest(), None);

    let first_path = root.join("first");
    let first = write(&first_path, "first result", None);
    let reply = f
        .service
        .workspace_file(&f.worker, "first", &first)
        .unwrap();
    let (sequence, at_ms) = latest().expect("committed new artifact");
    let committed = snapshot();
    assert_eq!(sequence, committed.seq);
    assert_eq!(
        std::fs::read_to_string(&first_path).unwrap(),
        "first result"
    );
    assert_eq!(
        committed.latest_workspace_write_progress(&f.assignment, at_ms, at_ms),
        Some((sequence, at_ms))
    );
    assert_eq!(
        committed.latest_workspace_write_progress(&f.assignment, 1, at_ms - 1),
        None
    );
    assert_eq!(
        committed.latest_workspace_write_progress(&f.assignment, at_ms + 1, u64::MAX),
        None
    );

    let mut legacy = committed;
    let id = legacy.assignments[&f.assignment]
        .effects
        .keys()
        .next()
        .unwrap()
        .clone();
    legacy
        .receipts
        .get_mut(&id)
        .unwrap()
        .ids
        .retain(|key, _| key == "sha256" || key == "artifact");
    assert_eq!(
        legacy.latest_workspace_write_progress(&f.assignment, 1, u64::MAX),
        None
    );

    assert_eq!(
        f.service
            .workspace_file(&f.worker, "first", &first)
            .unwrap(),
        reply
    );
    assert_eq!(snapshot().seq, sequence);
    f.service
        .workspace_file(
            &f.worker,
            "duplicate-content",
            &write(&root.join("copy"), "first result", None),
        )
        .unwrap();
    assert!(snapshot().seq > sequence);
    assert_eq!(latest(), Some((sequence, at_ms)));

    f.service
        .workspace_file(
            &f.worker,
            "second",
            &write(&root.join("second"), "another result", None),
        )
        .unwrap();
    assert_eq!(latest().unwrap().0, snapshot().seq);
    assert!(latest().unwrap().0 > sequence);
}

#[test]
fn actual_file_write_receipt_replay_changed_payload_and_full_manifest_backup() {
    let f = fixture();
    let path = Path::new(&f.workspace.worktree).join("code.rs");
    let op = write(&path, "fn answer() -> u8 { 42 }", None);
    let reply = f.service.workspace_file(&f.worker, "write-1", &op).unwrap();
    assert_eq!(
        fs::read_to_string(&path).unwrap(),
        "fn answer() -> u8 { 42 }"
    );
    assert_eq!(
        f.service.workspace_file(&f.worker, "write-1", &op).unwrap(),
        reply
    );
    assert!(matches!(
        f.service
            .workspace_file(&f.worker, "write-1", &write(&path, "different", None)),
        Err(Error::IdempotencyConflict)
    ));
    let (commit, s) = f.service.published().unwrap();
    assert_eq!(s.schema, 4);
    assert_eq!(
        s.assignments[&f.assignment]
            .effects
            .values()
            .next()
            .unwrap()
            .state,
        EffectState::Succeeded
    );
    let artifact = reply.artifact.unwrap();
    assert_eq!(
        f.service
            .read_artifact(
                &Authority::from_verified_host(s.binding.clone(), Principal::Runtime),
                &artifact,
                FILE_BYTES_LIMIT
            )
            .unwrap(),
        fs::read(&path).unwrap()
    );
    let backup = f._temp.path().join("backup");
    assert_eq!(f.service.export(&backup).unwrap(), commit);
    let restored = TicketService::open_offline(&backup, s.binding).unwrap();
    assert_eq!(restored.published().unwrap().1.schema, 4);
}

#[test]
fn schema_four_file_evidence_survives_stopped_offline_transfer_without_downgrade() {
    file_evidence_transfer_preserves_schema(false, false, false);
}

#[test]
fn schema_five_project_and_file_evidence_survive_stopped_transfer_without_downgrade() {
    file_evidence_transfer_preserves_schema(true, false, false);
}

#[test]
fn schema_six_sprint_project_and_file_evidence_survive_stopped_transfer() {
    file_evidence_transfer_preserves_schema(true, true, false);
}

#[test]
fn schema_seven_planning_sprint_project_and_file_evidence_survive_stopped_transfer() {
    file_evidence_transfer_preserves_schema(true, true, true);
}

fn file_evidence_transfer_preserves_schema(
    with_project: bool,
    with_sprint: bool,
    with_planning: bool,
) {
    let f = fixture();
    if with_project {
        let snapshot = f.service.published().unwrap().1;
        let host = Authority::from_verified_host(
            snapshot.binding.clone(),
            Principal::User {
                user_id: "owner".into(),
            },
        );
        let linked = execute(
            &f.service,
            &host,
            "linked-work",
            vec![
                Operation::Create {
                    temp_id: "project-work".into(),
                    kind: TicketKind::Work,
                    parent: None,
                    depends_on: BTreeSet::new(),
                    contract: snapshot.tickets.values().next().unwrap().contract.clone(),
                },
                Operation::AssociateProject {
                    ticket_id: "project-work".into(),
                    project_id: bamboo_domain::ProjectId::parse("durable-project").unwrap(),
                },
            ],
        )
        .unwrap();
        if with_sprint {
            let sprint_id = SprintId::parse("planning").unwrap();
            for (operation_id, action) in [
                (
                    "create-sprint",
                    SprintAction::Create {
                        definition: SprintDefinition {
                            name: "Planning".into(),
                            goal: "Preserve evidence".into(),
                            starts_at: None,
                            ends_at: None,
                        },
                    },
                ),
                (
                    "add-sprint-member",
                    SprintAction::Add {
                        expected_revision: 1,
                        work_id: linked.ids["project-work"].clone(),
                    },
                ),
            ] {
                let s = f.service.published().unwrap().1;
                f.service
                    .execute_sprint(
                        &host,
                        &SprintCommand {
                            operation_id: operation_id.into(),
                            binding: s.binding,
                            expected_seq: s.seq,
                            expected_epoch: s.authority_epoch,
                            project_id: bamboo_domain::ProjectId::parse("durable-project").unwrap(),
                            sprint_id: sprint_id.clone(),
                            source: "schema transfer fixture".into(),
                            action,
                        },
                    )
                    .unwrap();
            }
        }
    }
    let path = Path::new(&f.workspace.worktree).join("code.rs");
    let artifact = f
        .service
        .workspace_file(&f.worker, "write", &write(&path, "immutable code", None))
        .unwrap()
        .artifact
        .unwrap();
    if with_planning {
        let s = f.service.published().unwrap().1;
        let work_id = s.assignments[&f.assignment].work_id.clone();
        let user = Authority::from_verified_host(
            s.binding.clone(),
            Principal::User {
                user_id: "owner".into(),
            },
        );
        execute(
            &f.service,
            &user,
            "owner-plan",
            vec![Operation::SetPlanningMetadata {
                ticket_id: work_id.clone(),
                expected_record_revision: s.tickets[&work_id].record_revision,
                priority: bamboo_domain::TaskPriority::High,
                expected_completion_at: Some("2026-12-01T18:00:00+08:00".into()),
            }],
        )
        .unwrap();
    }
    let s = f.service.published().unwrap().1;
    let runtime = Authority::from_verified_host(s.binding.clone(), Principal::Runtime);
    execute(
        &f.service,
        &runtime,
        "stop",
        vec![
            Operation::OutcomeUnknown {
                assignment_id: f.assignment.clone(),
                reason: "deterministic stopped transfer fixture".into(),
            },
            Operation::ConfirmStopped {
                assignment_id: f.assignment.clone(),
                effects_reconciled: true,
            },
        ],
    )
    .unwrap();
    let root = f._temp.path().join("authority");
    let copy = f._temp.path().join("copy");
    drop(f.service);
    let source = TicketService::open_offline(&root, s.binding).unwrap();
    let (commit, s) = source.published().unwrap();
    let request = MigrationRequest {
        operation_id: "transfer".into(),
        binding: s.binding.clone(),
        expected_commit: commit,
        expected_seq: s.seq,
        expected_epoch: s.authority_epoch,
        source_root: root.canonicalize().unwrap().to_string_lossy().into_owned(),
        destination_root: canonical_migration_destination(&copy).unwrap(),
        supervisor_snapshot_hash: None,
    };
    let user = Authority::from_verified_host(
        s.binding.clone(),
        Principal::User {
            user_id: "human".into(),
        },
    );
    let proof = StoppedScopeProof::from_verified_host(s.binding.clone());
    source
        .retire_for_migration(&user, &request, &proof)
        .unwrap();
    source
        .export_retired_migration(&user, &request, &proof)
        .unwrap();
    let destination = TicketService::open_offline(&copy, s.binding).unwrap();
    destination
        .activate_migrated_copy(&source, &user, &request, &proof)
        .unwrap();
    let migrated = destination.published().unwrap().1;
    assert_eq!(
        migrated.schema,
        if with_planning {
            7
        } else if with_sprint {
            6
        } else if with_project {
            5
        } else {
            4
        }
    );
    assert_eq!(migrated.sprint.sprints.len(), usize::from(with_sprint));
    if with_sprint {
        let sprint = &migrated.sprint.sprints[&SprintId::parse("planning").unwrap()];
        assert_eq!(sprint.history.len(), 1);
        assert_eq!(sprint.members.len(), 1);
    }
    assert_eq!(migrated.project.links.len(), usize::from(with_project));
    if with_planning {
        let work_id = &migrated.assignments[&f.assignment].work_id;
        assert_eq!(
            migrated.tickets[work_id].priority,
            bamboo_domain::TaskPriority::High
        );
        assert_eq!(
            migrated.tickets[work_id].expected_completion_at.as_deref(),
            Some("2026-12-01T18:00:00+08:00")
        );
        assert_eq!(migrated.receipts["owner-plan"].principal, "user:owner");
    }
    assert_eq!(
        destination
            .read_artifact(&user, &artifact, FILE_BYTES_LIMIT)
            .unwrap(),
        b"immutable code"
    );
}

#[test]
fn stale_read_cannot_overwrite_concurrent_file_change() {
    let f = fixture();
    let path = Path::new(&f.workspace.worktree).join("code.rs");
    fs::write(&path, "old").unwrap();
    let read = f
        .service
        .workspace_file(
            &f.worker,
            "read",
            &FileOperation::Read {
                file_path: path.to_string_lossy().into_owned(),
            },
        )
        .unwrap();
    fs::write(&path, "changed outside run").unwrap();
    assert!(matches!(
        f.service
            .workspace_file(&f.worker, "write", &write(&path, "new", Some(read.sha256))),
        Err(Error::RevisionConflict)
    ));
    assert_eq!(fs::read_to_string(path).unwrap(), "changed outside run");
    assert!(f.service.published().unwrap().1.assignments[&f.assignment]
        .effects
        .is_empty());
}

#[test]
fn external_editor_fixture_process() {
    use std::os::unix::fs::PermissionsExt;
    let Some(path) = std::env::var_os("BAMBOO_TICKET_EDITOR_PATH") else {
        return;
    };
    let path = Path::new(&path);
    match std::env::var("BAMBOO_TICKET_EDITOR_MODE").unwrap().as_str() {
        "replace" => {
            let staging = path.with_extension("editor-temp");
            fs::write(&staging, "external editor result").unwrap();
            fs::set_permissions(&staging, fs::Permissions::from_mode(0o644)).unwrap();
            fs::rename(staging, path).unwrap();
        }
        "in-place" => fs::write(path, "external editor result").unwrap(),
        "create" => {
            fs::write(path, "external editor result").unwrap();
            fs::set_permissions(path, fs::Permissions::from_mode(0o644)).unwrap();
        }
        "same-bytes-replacement" => {
            let staging = path.with_extension("editor-temp");
            fs::write(&staging, "old").unwrap();
            fs::set_permissions(&staging, fs::Permissions::from_mode(0o644)).unwrap();
            fs::rename(staging, path).unwrap();
        }
        "mode-only" => fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap(),
        other => panic!("unsupported fixture mode {other}"),
    }
}

#[test]
fn external_edit_during_started_publication_is_not_overwritten_and_stays_fenced() {
    check_external_editor_window(&["replace", "in-place", "create"]);
}

#[test]
fn external_inode_or_mode_change_with_same_bytes_during_publication_stays_fenced() {
    check_external_editor_window(&["same-bytes-replacement", "mode-only"]);
}

fn check_external_editor_window(modes: &[&'static str]) {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    for &mode in modes {
        let f = fixture();
        let path = Path::new(&f.workspace.worktree).join("code.rs");
        let expected = if mode == "create" {
            None
        } else {
            fs::write(&path, "old").unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
            Some(content_hash(b"old"))
        };
        let op = write(&path, "Worker result", expected);
        let editor_path = path.clone();
        let fired = Arc::new(AtomicBool::new(false));
        let observed = fired.clone();
        f.service.set_publication_fault(Some(Arc::new(move |point| {
            if point == FaultPoint::AfterHeadRename && !observed.swap(true, Ordering::SeqCst) {
                let status = std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", "external_editor_fixture_process", "--nocapture"])
                    .env("BAMBOO_TICKET_EDITOR_PATH", &editor_path)
                    .env("BAMBOO_TICKET_EDITOR_MODE", mode)
                    .status()?;
                assert!(status.success());
            }
            Ok(())
        })));
        let before = f.service.published().unwrap();
        let result = f.service.workspace_file(&f.worker, "window-write", &op);
        f.service.set_publication_fault(None);
        if mode != "create" {
            assert!(
                matches!(result, Err(Error::ScopeDenied(_))),
                "{mode}: {result:?}"
            );
            assert!(
                !fired.load(Ordering::SeqCst),
                "replacement must fail before Started publication"
            );
            assert_eq!(
                serde_json::to_value(f.service.published().unwrap()).unwrap(),
                serde_json::to_value(before).unwrap()
            );
            assert_eq!(fs::read_to_string(&path).unwrap(), "old");
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o644
            );
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "external_editor_fixture_process", "--nocapture"])
                .env("BAMBOO_TICKET_EDITOR_PATH", &path)
                .env("BAMBOO_TICKET_EDITOR_MODE", mode)
                .status()
                .unwrap();
            assert!(status.success());
            let external = fs::read(&path).unwrap();
            assert!(matches!(
                f.service.workspace_file(
                    &f.worker,
                    "external-existing",
                    &write(&path, "Worker result", Some(content_hash(&external)))
                ),
                Err(Error::ScopeDenied(_))
            ));
            assert_eq!(fs::read(&path).unwrap(), external);
            assert!(f.service.published().unwrap().1.assignments[&f.assignment]
                .effects
                .is_empty());
            continue;
        }
        assert!(fired.load(Ordering::SeqCst));
        assert!(
            matches!(result, Err(Error::RevisionConflict)),
            "{mode}: {result:?}"
        );
        let external_content = if matches!(mode, "same-bytes-replacement" | "mode-only") {
            "old"
        } else {
            "external editor result"
        };
        assert_eq!(fs::read_to_string(&path).unwrap(), external_content);
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            if mode == "mode-only" { 0o755 } else { 0o644 }
        );
        let snapshot = f.service.published().unwrap().1;
        let effects = &snapshot.assignments[&f.assignment].effects;
        assert_eq!(effects.len(), 1);
        let (id, effect) = effects.iter().next().unwrap();
        assert_eq!(effect.state, EffectState::Started);
        assert!(!snapshot.receipts.contains_key(id));
        assert_eq!(
            snapshot.latest_workspace_write_progress(&f.assignment, 1, u64::MAX),
            None
        );
        assert!(matches!(
            f.service.workspace_file(&f.worker, "window-write", &op),
            Err(Error::ResourceBlocked(_))
        ));
        assert!(matches!(
            f.service.workspace_file(
                &f.worker,
                "new-write",
                &write(
                    &path,
                    "later",
                    Some(content_hash(external_content.as_bytes()))
                )
            ),
            Err(Error::ResourceBlocked(_))
        ));
        assert!(fs::read_dir(&f.workspace.worktree)
            .unwrap()
            .all(|entry| !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".ticket-file-")));
    }
}

#[test]
fn complete_read_respects_encoded_host_reply_budget_without_truncation() {
    let f = fixture();
    let path = Path::new(&f.workspace.worktree).join("bounded.txt");
    let seq = f.service.published().unwrap().1.seq;
    for content in ["a".repeat(FILE_BYTES_LIMIT), "\u{0001}".repeat(4096)] {
        assert!(content.len() <= FILE_BYTES_LIMIT);
        fs::write(&path, &content).unwrap();
        assert!(matches!(
            f.service.workspace_file(
                &f.worker,
                "read-too-large",
                &FileOperation::Read {
                    file_path: path.to_string_lossy().into_owned(),
                }
            ),
            Err(Error::ContextBudgetExceeded)
        ));
        assert_eq!(fs::read_to_string(&path).unwrap(), content);
    }
    let content = "a".repeat(16000);
    fs::write(&path, &content).unwrap();
    let reply = f
        .service
        .workspace_file(
            &f.worker,
            "read-bounded",
            &FileOperation::Read {
                file_path: path.to_string_lossy().into_owned(),
            },
        )
        .unwrap();
    assert_eq!(reply.content.as_deref(), Some(content.as_str()));
    assert!(
        serde_json::to_vec(&serde_json::json!({"result": reply}))
            .unwrap()
            .len()
            <= 16384
    );
    assert_eq!(f.service.published().unwrap().1.seq, seq);
}

#[test]
fn legacy_complete_read_rejects_large_sources_without_truncating() {
    let f = fixture_with_workspace(".bamboo/worktrees/worker", &[]);
    let path = Path::new(&f.workspace.worktree).join("large-source.rs");
    let content = "// actual source line\n".repeat(8000);
    fs::write(&path, &content).unwrap();
    let seq = f.service.published().unwrap().1.seq;
    assert!(matches!(
        f.service.workspace_file(
            &f.worker,
            "large-complete",
            &FileOperation::Read {
                file_path: path.to_string_lossy().into_owned(),
            }
        ),
        Err(Error::ContextBudgetExceeded)
    ));
    assert_eq!(fs::read_to_string(path).unwrap(), content);
    assert_eq!(f.service.published().unwrap().1.seq, seq);
}

#[test]
fn runtime_control_cache_cannot_be_read_or_overwritten() {
    let f = fixture();
    let cache = Path::new(&f.workspace.worktree).join(".bamboo");
    fs::create_dir(&cache).unwrap();
    let path = cache.join("private-state.json");
    fs::write(&path, "private runtime state").unwrap();
    for component in [".bamboo", ".BAMBOO", ".Bamboo", ".git", ".GIT", ".Git"] {
        let alias = Path::new(&f.workspace.worktree)
            .join(component)
            .join("private-state.json");
        for op in [
            FileOperation::Read {
                file_path: alias.to_string_lossy().into_owned(),
            },
            read_pages::paged(&alias, 0, 12000, None),
            write(
                &alias,
                "corrupt",
                Some(content_hash(b"private runtime state")),
            ),
        ] {
            assert!(matches!(
                f.service.workspace_file(&f.worker, "control-cache", &op),
                Err(Error::ScopeDenied(_))
            ));
        }
    }
    assert_eq!(fs::read_to_string(path).unwrap(), "private runtime state");
    assert!(f.service.published().unwrap().1.assignments[&f.assignment]
        .effects
        .is_empty());
}

#[test]
fn host_data_ancestor_does_not_hide_frozen_worktree_source_or_new_artifacts() {
    let f = fixture_with_workspace(".bamboo/worktrees/worker", &[]);
    let root = Path::new(&f.workspace.worktree);
    let source = root.join("source.rs");
    fs::write(&source, "fn actual_source() {}\n").unwrap();
    let reply = f
        .service
        .workspace_file(
            &f.worker,
            "source",
            &FileOperation::Read {
                file_path: source.to_string_lossy().into_owned(),
            },
        )
        .unwrap();
    assert_eq!(reply.content.as_deref(), Some("fn actual_source() {}\n"));
    assert_eq!(reply.sha256, content_hash(b"fn actual_source() {}\n"));
    let destination = root.join("handoff.txt");
    let reply = f
        .service
        .workspace_file(&f.worker, "handoff", &write(&destination, "observed", None))
        .unwrap();
    assert_eq!(fs::read_to_string(destination).unwrap(), "observed");
    assert_eq!(reply.artifact.unwrap().sha256, content_hash(b"observed"));
}

#[test]
fn nested_write_root_cannot_authorize_workspace_control_directories() {
    for control in [".bamboo", ".BAMBOO", ".Bamboo", ".git", ".GIT", ".Git"] {
        let relative = format!("nested/{control}/cache");
        let f = fixture_with_workspace(".bamboo/worktrees/worker", &[&relative]);
        let root = Path::new(&f.workspace.write_roots[0]);
        let existing = root.join("state.json");
        fs::write(&existing, "private state").unwrap();
        let absent = root.join("new.json");
        let seq = f.service.published().unwrap().1.seq;
        for op in [
            FileOperation::Read {
                file_path: existing.to_string_lossy().into_owned(),
            },
            read_pages::paged(&existing, 0, 12000, None),
            write(&absent, "corrupt", None),
        ] {
            assert!(matches!(
                f.service.workspace_file(&f.worker, "control", &op),
                Err(Error::ScopeDenied(_))
            ));
        }
        assert_eq!(fs::read_to_string(existing).unwrap(), "private state");
        assert!(!absent.exists());
        assert_eq!(f.service.published().unwrap().1.seq, seq);
    }
}

#[test]
fn frozen_worktree_cannot_use_a_control_directory_as_its_root() {
    for control in [".bamboo", ".BAMBOO", ".git", ".GIT"] {
        let f = fixture_with_workspace(control, &[]);
        let path = Path::new(&f.workspace.worktree).join("state.json");
        assert!(matches!(
            f.service
                .workspace_file(&f.worker, "control-root", &write(&path, "corrupt", None)),
            Err(Error::ScopeDenied(_))
        ));
        assert!(!path.exists());
    }
}

#[test]
fn assignment_file_roots_cannot_contain_or_enter_ticket_storage() {
    for relative in ["", "authority"] {
        let f = fixture();
        let snapshot = f.service.published().unwrap().1;
        let host = Authority::from_verified_host(
            snapshot.binding.clone(),
            Principal::Supervisor {
                session_id: "root".into(),
            },
        );
        let worktree = f._temp.path().join(relative).canonicalize().unwrap();
        let path = worktree.join("forbidden.txt");
        let root = worktree.to_string_lossy().into_owned();
        let workspace = ExecutionWorkspace {
            worktree: root.clone(),
            write_roots: vec![root.clone()],
            claims: BTreeSet::from([format!("worktree:{root}")]),
            ..f.workspace.clone()
        };
        let contract = snapshot.tickets[&snapshot.assignments[&f.assignment].work_id]
            .contract
            .clone();
        // The existing admission guard rejects this before a Worker exists.
        // Do not bypass that guard just to exercise the later file-port fence.
        let result = execute(
            &f.service,
            &host,
            "storage-root",
            vec![
                Operation::Create {
                    temp_id: "unsafe".into(),
                    kind: TicketKind::Work,
                    parent: None,
                    depends_on: BTreeSet::new(),
                    contract,
                },
                Operation::Ready {
                    work_id: "unsafe".into(),
                },
                Operation::Start {
                    work_id: "unsafe".into(),
                    temp_id: "forbidden".into(),
                    workspace: Some(workspace),
                },
            ],
        );
        assert!(
            matches!(&result, Err(Error::ScopeDenied(reason)) if reason == "Ticket authority cannot be in a Worker write root"),
            "{result:?}"
        );
        assert!(!path.exists());
        assert_eq!(
            canonical_bytes(&f.service.published().unwrap().1).unwrap(),
            canonical_bytes(&snapshot).unwrap()
        );
    }
}

#[test]
fn traversal_symlinks_hardlinks_siblings_authority_and_git_are_denied() {
    use std::os::unix::fs::symlink;
    let f = fixture();
    let root = Path::new(&f.workspace.worktree);
    let outside = f._temp.path().join("outside");
    fs::write(&outside, "protected").unwrap();
    symlink(&outside, root.join("link")).unwrap();
    symlink(f._temp.path(), root.join("directory")).unwrap();
    fs::hard_link(&outside, root.join("hardlink")).unwrap();
    fs::create_dir(root.join(".git")).unwrap();
    let paths = [
        root.join("../outside"),
        root.join("link"),
        root.join("directory/outside"),
        root.join("hardlink"),
        root.join(".git/config"),
        outside.clone(),
        f._temp.path().join("authority/HEAD"),
    ];
    for (i, path) in paths.iter().enumerate() {
        assert!(
            f.service
                .workspace_file(
                    &f.worker,
                    &format!("attack-{i}"),
                    &write(path, "corrupt", None)
                )
                .is_err(),
            "{}",
            path.display()
        );
    }
    assert_eq!(fs::read_to_string(outside).unwrap(), "protected");
    assert!(f.service.published().unwrap().1.assignments[&f.assignment]
        .effects
        .is_empty());
}

#[test]
fn cancelled_generation_cannot_write_and_unstopped_owner_blocks_same_worktree() {
    let f = fixture();
    let snapshot = f.service.published().unwrap().1;
    let host = Authority::from_verified_host(
        snapshot.binding,
        Principal::Supervisor {
            session_id: "root".into(),
        },
    );
    let a = &snapshot.assignments[&f.assignment];
    execute(
        &f.service,
        &host,
        "cancel",
        vec![Operation::Cancel {
            work_id: a.work_id.clone(),
        }],
    )
    .unwrap();
    assert!(matches!(
        f.service.workspace_file(
            &f.worker,
            "late",
            &write(
                &Path::new(&f.workspace.worktree).join("late"),
                "old generation",
                None
            )
        ),
        Err(Error::ScopeDenied(_))
    ));
    let contract = snapshot.tickets[&a.work_id].contract.clone();
    execute(
        &f.service,
        &host,
        "other",
        vec![
            Operation::Create {
                temp_id: "w".into(),
                kind: TicketKind::Work,
                parent: None,
                depends_on: BTreeSet::new(),
                contract,
            },
            Operation::Ready {
                work_id: "w".into(),
            },
        ],
    )
    .unwrap();
    let other = f
        .service
        .published()
        .unwrap()
        .1
        .tickets
        .values()
        .find(|w| w.id != a.work_id)
        .unwrap()
        .id
        .clone();
    assert!(matches!(
        execute(
            &f.service,
            &host,
            "blocked",
            vec![Operation::Start {
                work_id: other,
                temp_id: "a".into(),
                workspace: Some(f.workspace)
            }]
        ),
        Err(Error::ResourceBlocked(_))
    ));
}

#[cfg(feature = "test-utils")]
#[test]
fn file_changed_but_receipt_publication_failed_never_repeats_effect() {
    use std::sync::Arc;
    let f = fixture();
    let path = Path::new(&f.workspace.worktree).join("code.rs");
    let op = write(&path, "new content", None);
    f.service.set_operation_publication_fault(
        "worker-file/".into(),
        Arc::new(|point| {
            if point == FaultPoint::BeforeHeadRename {
                Err(std::io::Error::from_raw_os_error(28))
            } else {
                Ok(())
            }
        }),
    );
    assert!(f.service.workspace_file(&f.worker, "write", &op).is_err());
    assert_eq!(fs::read_to_string(&path).unwrap(), "new content");
    f.service.set_publication_fault(None);
    assert!(matches!(
        f.service.workspace_file(&f.worker, "write", &op),
        Err(Error::ResourceBlocked(_))
    ));
    assert!(matches!(
        f.service.workspace_file(
            &f.worker,
            "new-call-id",
            &write(&path, "new content", Some(content_hash(b"new content"))),
        ),
        Err(Error::ResourceBlocked(_))
    ));
    assert_eq!(
        f.service.published().unwrap().1.assignments[&f.assignment]
            .effects
            .values()
            .next()
            .unwrap()
            .state,
        EffectState::Started
    );
    let binding = f.service.published().unwrap().1.binding;
    let root = f._temp.path().join("authority");
    drop(f.service);
    let restarted = TicketService::open(&root, binding).unwrap();
    let result = restarted.workspace_file(&f.worker, "write", &op);
    assert!(
        matches!(result, Err(Error::ScopeDenied(_))),
        "restart health {:?}, result {:?}",
        restarted.health(),
        result
    );
    assert_eq!(fs::read_to_string(path).unwrap(), "new content");
}

#[cfg(feature = "test-utils")]
fn unknown_file(f: &Fixture, name: &str) -> String {
    use std::sync::Arc;
    let path = Path::new(&f.workspace.worktree).join(name);
    f.service.set_operation_publication_fault(
        "worker-file/".into(),
        Arc::new(|point| {
            if point == FaultPoint::BeforeHeadRename {
                Err(std::io::Error::from_raw_os_error(28))
            } else {
                Ok(())
            }
        }),
    );
    assert!(f
        .service
        .workspace_file(&f.worker, name, &write(&path, "intended code", None))
        .is_err());
    f.service.set_publication_fault(None);
    f.service.published().unwrap().1.assignments[&f.assignment]
        .effects
        .iter()
        .find(|(_, e)| {
            e.file_intent
                .as_ref()
                .unwrap()
                .canonical_request
                .contains(name)
        })
        .unwrap()
        .0
        .clone()
}

#[cfg(feature = "test-utils")]
fn stopped(f: &Fixture) {
    let s = f.service.published().unwrap().1;
    execute(
        &f.service,
        &Authority::from_verified_host(s.binding, Principal::Runtime),
        "actual-stop",
        vec![Operation::RuntimeStopped {
            assignment_id: f.assignment.clone(),
            receipt: s.assignments[&f.assignment].runtime.clone().unwrap(),
            completed: false,
        }],
    )
    .unwrap();
}

#[cfg(feature = "test-utils")]
fn user(f: &Fixture) -> Authority {
    Authority::from_verified_host(
        f.service.published().unwrap().1.binding,
        Principal::User {
            user_id: "operator".into(),
        },
    )
}

#[cfg(feature = "test-utils")]
#[test]
fn explicit_observed_file_ack_requires_stop_and_releases_only_without_retry_or_acceptance() {
    use std::os::unix::fs::MetadataExt;
    let f = fixture();
    let effect = unknown_file(&f, "recover.rs");
    let who = user(&f);
    assert!(f
        .service
        .file_reconciliation_plan(
            &who,
            &f.assignment,
            &effect,
            "file-reconcile/one",
            "verified bytes"
        )
        .unwrap()
        .request
        .is_none());
    assert!(matches!(
        f.service
            .file_reconciliation_plan(&f.worker, &f.assignment, &effect, "x", "e"),
        Err(Error::ScopeDenied(_))
    ));
    stopped(&f);
    let plan = f
        .service
        .file_reconciliation_plan(
            &who,
            &f.assignment,
            &effect,
            "file-reconcile/one",
            "verified intended code after stop",
        )
        .unwrap();
    let request = plan.request.unwrap();
    let path = Path::new(&f.workspace.worktree).join("recover.rs");
    let inode = fs::metadata(&path).unwrap().ino();
    let receipt = f.service.reconcile_file_effect(&who, &request).unwrap();
    assert_eq!(receipt.ids["resource_released"], "true");
    assert_eq!(fs::metadata(&path).unwrap().ino(), inode);
    assert_eq!(fs::read_to_string(&path).unwrap(), "intended code");
    let s = f.service.published().unwrap().1;
    let a = &s.assignments[&f.assignment];
    let w = &s.tickets[&a.work_id];
    assert_eq!(a.state, AssignmentState::Failed);
    assert_eq!(w.state, WorkState::Blocked);
    assert!(w.active_assignment.is_none());
    assert!(s.submissions.is_empty());
    assert!(a.effects[&effect]
        .provider_receipt
        .as_ref()
        .unwrap()
        .starts_with("local-file-observed:"));
    assert_eq!(
        f.service.reconcile_file_effect(&who, &request).unwrap(),
        receipt
    );
    let mut changed = request.clone();
    changed.evidence.push('!');
    assert!(matches!(
        f.service.reconcile_file_effect(&who, &changed),
        Err(Error::IdempotencyConflict)
    ));
    let other = Authority::from_verified_host(
        s.binding,
        Principal::User {
            user_id: "other".into(),
        },
    );
    assert!(matches!(
        f.service.reconcile_file_effect(&other, &request),
        Err(Error::ScopeDenied(_))
    ));
    assert!(matches!(
        f.service.authorize_tool(&f.worker, "Write"),
        Err(Error::ScopeDenied(_))
    ));
    let host = Authority::from_verified_host(
        f.service.published().unwrap().1.binding,
        Principal::Supervisor {
            session_id: "root".into(),
        },
    );
    execute(
        &f.service,
        &host,
        "explicit-next",
        vec![
            Operation::Ready {
                work_id: a.work_id.clone(),
            },
            Operation::Start {
                work_id: a.work_id.clone(),
                temp_id: "next".into(),
                workspace: Some(f.workspace.clone()),
            },
        ],
    )
    .unwrap();
    assert_eq!(
        f.service.published().unwrap().1.tickets[&a.work_id].generation,
        2
    );
}

#[cfg(feature = "test-utils")]
#[test]
fn changed_file_stale_plan_and_one_of_two_effects_never_release_unresolved_claims() {
    let mut f = fixture();
    let first = unknown_file(&f, "one.rs");
    // Inspect an existing full ledger with multiple uncertain file intents.
    // The current live port prevents creating another Write after uncertainty.
    let root = f._temp.path().join("authority");
    let binding = f.service.published().unwrap().1.binding;
    drop(f.service);
    let mut store = store::FileStore::open(&root, binding.clone()).unwrap();
    let mut s = store.published.as_ref().unwrap().1.clone();
    s.seq += 1;
    let a = s.assignments.get_mut(&f.assignment).unwrap();
    let mut second_effect = a.effects[&first].clone();
    let second_path = Path::new(&f.workspace.worktree).join("two.rs");
    fs::write(&second_path, "intended code").unwrap();
    let canonical = canonical_bytes(&write(&second_path, "intended code", None)).unwrap();
    second_effect.action_fingerprint = content_hash(&canonical);
    second_effect
        .file_intent
        .as_mut()
        .unwrap()
        .canonical_request = String::from_utf8(canonical).unwrap();
    let second = format!(
        "worker-file/{}",
        content_hash(b"fixture-second-frozen-intent")
    );
    a.effects.insert(second.clone(), second_effect);
    a.record_revision += 1;
    a.updated_seq = s.seq;
    store.publish(s).unwrap();
    drop(store);
    f.service = TicketService::open(&root, binding).unwrap();
    stopped(&f);
    let who = user(&f);
    let r = f
        .service
        .file_reconciliation_plan(
            &who,
            &f.assignment,
            &first,
            "file-reconcile/first",
            "inspect",
        )
        .unwrap()
        .request
        .unwrap();
    let path = Path::new(&f.workspace.worktree).join("one.rs");
    fs::write(&path, "different").unwrap();
    assert!(matches!(
        f.service.reconcile_file_effect(&who, &r),
        Err(Error::RevisionConflict)
    ));
    assert!(f
        .service
        .file_reconciliation_plan(&who, &f.assignment, &first, "other", "inspect")
        .unwrap()
        .request
        .is_none());
    fs::write(&path, "intended code").unwrap();
    let receipt = f.service.reconcile_file_effect(&who, &r).unwrap();
    assert_eq!(receipt.ids["resource_released"], "false");
    assert_eq!(
        f.service.published().unwrap().1.assignments[&f.assignment].state,
        AssignmentState::OutcomeUnknown
    );
    let mut stale = r;
    stale.operation_id = "file-reconcile/stale".into();
    assert!(matches!(
        f.service.reconcile_file_effect(&who, &stale),
        Err(Error::RevisionConflict)
    ));
    let r = f
        .service
        .file_reconciliation_plan(
            &who,
            &f.assignment,
            &second,
            "file-reconcile/second",
            "inspect",
        )
        .unwrap()
        .request
        .unwrap();
    assert_eq!(
        f.service.reconcile_file_effect(&who, &r).unwrap().ids["resource_released"],
        "true"
    );
}

#[cfg(feature = "test-utils")]
#[test]
fn metadata_failure_replays_frozen_observation_receipt_and_schema_three_remains_quarantined() {
    use std::sync::Arc;
    let f = fixture();
    let effect = unknown_file(&f, "recover.rs");
    stopped(&f);
    let who = user(&f);
    let r = f
        .service
        .file_reconciliation_plan(
            &who,
            &f.assignment,
            &effect,
            "file-reconcile/fault",
            "inspect",
        )
        .unwrap()
        .request
        .unwrap();
    f.service.set_operation_publication_fault(
        "file-reconcile/".into(),
        Arc::new(|p| {
            if p == FaultPoint::BeforeHeadRename {
                Err(std::io::Error::from_raw_os_error(13))
            } else {
                Ok(())
            }
        }),
    );
    assert!(f.service.reconcile_file_effect(&who, &r).is_err());
    f.service.set_publication_fault(None);
    assert_eq!(
        f.service.published().unwrap().1.assignments[&f.assignment].effects[&effect].state,
        EffectState::Started
    );
    let path = Path::new(&f.workspace.worktree).join("recover.rs");
    assert_eq!(fs::read_to_string(&path).unwrap(), "intended code");
    let root = f._temp.path().join("authority");
    let binding = f.service.published().unwrap().1.binding;
    drop(f.service);
    let service = TicketService::open_offline(&root, binding.clone()).unwrap();
    let receipt = service.reconcile_file_effect(&who, &r).unwrap();
    assert!(matches!(service.health(), Health::ReadOnly { .. }));
    drop(service);
    let service = TicketService::open_offline(&root, binding.clone()).unwrap();
    assert_eq!(service.reconcile_file_effect(&who, &r).unwrap(), receipt);
    drop(service);
    // Produce the exact supported prior format with complete immutable objects,
    // not a malformed/truncated on-disk edit. A legacy unknown cannot be cleared.
    let mut store = store::FileStore::open(&root, binding.clone()).unwrap();
    let mut s = store.published.as_ref().unwrap().1.clone();
    s.seq += 1;
    s.schema = 3;
    let e = s
        .assignments
        .get_mut(&f.assignment)
        .unwrap()
        .effects
        .get_mut(&effect)
        .unwrap();
    e.file_intent = None;
    e.state = EffectState::Started;
    e.provider_receipt = None;
    s.assignments.get_mut(&f.assignment).unwrap().state = AssignmentState::OutcomeUnknown;
    s.receipts.remove(&effect);
    s.receipts.remove(&r.operation_id);
    store.publish(s).unwrap();
    drop(store);
    let service = TicketService::open_offline(&root, binding).unwrap();
    assert!(service
        .file_reconciliation_plan(&who, &f.assignment, &effect, "legacy", "inspect")
        .unwrap()
        .request
        .is_none());
}

#[cfg(feature = "test-utils")]
#[test]
fn offline_observation_uncertain_head_keeps_readonly_until_verified_reopen() {
    use std::{os::unix::fs::MetadataExt, sync::Arc};
    let f = fixture();
    let effect = unknown_file(&f, "uncertain.rs");
    stopped(&f);
    let who = user(&f);
    let r = f
        .service
        .file_reconciliation_plan(
            &who,
            &f.assignment,
            &effect,
            "file-reconcile/uncertain",
            "inspect",
        )
        .unwrap()
        .request
        .unwrap();
    let root = f._temp.path().join("authority");
    let binding = f.service.published().unwrap().1.binding;
    let path = Path::new(&f.workspace.worktree).join("uncertain.rs");
    let inode = fs::metadata(&path).unwrap().ino();
    assert!(TicketService::open_offline(&root, binding.clone()).is_err());
    drop(f.service);
    let service = TicketService::open_offline(&root, binding.clone()).unwrap();
    service.set_operation_publication_fault(
        "file-reconcile/".into(),
        Arc::new(|point| {
            if point == FaultPoint::AfterHeadRename {
                Err(std::io::Error::from_raw_os_error(13))
            } else {
                Ok(())
            }
        }),
    );
    assert!(service.reconcile_file_effect(&who, &r).is_err());
    service.set_publication_fault(None);
    assert!(matches!(
        service.reconcile_file_effect(&who, &r),
        Err(Error::AuthorityUnavailable(_))
    ));
    assert!(service
        .file_reconciliation_plan(&who, &f.assignment, &effect, "fresh", "inspect")
        .unwrap()
        .request
        .is_none());
    assert_eq!(fs::metadata(&path).unwrap().ino(), inode);
    drop(service);
    let service = TicketService::open_offline(&root, binding).unwrap();
    assert_eq!(
        service.reconcile_file_effect(&who, &r).unwrap().ids["resource_released"],
        "true"
    );
    assert!(matches!(service.health(), Health::ReadOnly { .. }));
    assert_eq!(fs::metadata(path).unwrap().ino(), inode);
}

#[test]
fn declared_patch_is_reviewable_exact_and_never_modifies_the_source() {
    let (f, owner, workspace, work_id) = output_guard_fixture();
    let mut contract = f.service.published().unwrap().1.tickets[&work_id]
        .contract
        .clone();
    contract.allowed_tools.insert("Read".into());
    execute(
        &f.service,
        &owner,
        "authorize-patch",
        vec![
            Operation::SetArtifactVerification {
                work_id: work_id.clone(),
                expected_sha256: None,
                required_new_files: ["fix.patch".to_owned()].into(),
            },
            Operation::UpdateContract {
                work_id: work_id.clone(),
                contract,
            },
        ],
    )
    .unwrap();
    let root = Path::new(&workspace.worktree);
    let file = root.join("example.rs");
    let output = root.join("fix.patch");
    let original = "fn main() {}\n";
    fs::write(&file, original).unwrap();
    let (worker, _, _, _) = start_output_work(&f, &owner, &workspace, &work_id, "patch");
    let mut src = PatchSource {
        file_path: file.to_str().unwrap().to_owned(),
        sha256: content_hash(original.as_bytes()),
    };
    let proposed = write(&output, "fn main() { println!(\"hello\"); }", None);
    let action = |op: &FileOperation, source: &PatchSource| {
        f.service.workspace_patch(&worker, "propose", op, source)
    };
    assert!(action(&write(&root.join("other.patch"), "no", None), &src).is_err());
    let saved = src.file_path.clone();
    src.file_path = format!("{}/../example.rs", workspace.worktree);
    assert!(action(&proposed, &src).is_err());
    src.file_path = saved;
    fs::write(&file, "changed").unwrap();
    assert!(matches!(
        action(&proposed, &src),
        Err(Error::RevisionConflict)
    ));
    assert!(!output.exists());
    fs::write(&file, original).unwrap();
    let result = action(&proposed, &src).unwrap();
    assert!(result.artifact.is_some());
    assert_eq!(action(&proposed, &src).unwrap(), result);
    assert_eq!(fs::read_to_string(&file).unwrap(), original);
    let patch = fs::read_to_string(&output).unwrap();
    assert!(patch.contains("--- a/example.rs\n+++ b/example.rs\n"));
    assert!(patch.contains(&src.sha256));
    assert_eq!(result.sha256, content_hash(patch.as_bytes()));
    let check = std::process::Command::new("git")
        .current_dir(root)
        .args(["apply", "--check", "fix.patch"])
        .output()
        .unwrap();
    assert!(
        check.status.success(),
        "{}",
        String::from_utf8_lossy(&check.stderr)
    );
    fs::write(&file, "a later edit").unwrap();
    assert_eq!(action(&proposed, &src).unwrap(), result);
    assert!(matches!(
        action(&write(&output, "different", None), &src),
        Err(Error::IdempotencyConflict)
    ));
    assert!(matches!(
        f.service
            .workspace_file(&worker, "propose", &write(&output, &patch, None)),
        Err(Error::IdempotencyConflict)
    ));
    src.sha256 = content_hash(b"a later edit");
    assert!(matches!(
        action(&proposed, &src),
        Err(Error::IdempotencyConflict)
    ));
    assert_eq!(fs::read_to_string(&file).unwrap(), "a later edit");
}
