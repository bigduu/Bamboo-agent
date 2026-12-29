//! Deterministic canonical-store/admission tests. These do not launch a Worker
//! or replace the separate fresh-process P5 end-to-end acceptance.
use super::result::TICKET_OWNED_STOP_KEY;
use super::*;
use bamboo_domain::{SessionInboxLimits, DEFAULT_SUPERVISOR_SESSION_ID};
use bamboo_storage::{FileSessionInbox, LockedSessionStore, SessionStoreV2};
use bamboo_tickets::{Contract, FaultPoint, TicketKind};
use std::collections::BTreeSet;
mod token_budget;

fn save_owned_stop_fixture(child: &mut Session, completed: bool) {
    let receipt = read_dispatch(child).unwrap().unwrap().receipt.unwrap();
    child.metadata.insert(
        TICKET_OWNED_STOP_KEY.into(),
        serde_json::json!({
            "receipt":receipt,"child_birth":child.created_at,"pid":1234,"completed":completed
        })
        .to_string(),
    );
    child.metadata_version += 1;
}

#[tokio::test]
async fn ticket_completed_checkpoint_recovers_unpublished_stop_and_submission_after_restart() {
    let mut f = Fixture::new().await;
    let _registration = f
        .runtime
        .router
        .register_run(&f.child.id, "host-run")
        .await
        .unwrap();
    admit_ticket_run(&f.service, &f.runtime, &mut f.child, "host-run")
        .await
        .unwrap();
    let receipt = read_dispatch(&f.child).unwrap().unwrap().receipt.unwrap();
    // Controlled Host checkpoint fixture, not a real process-stop assertion.
    f.child.metadata.insert("ticket.runtime.owned_stop.v1".into(), serde_json::json!({"receipt":receipt,"child_birth":f.child.created_at,"pid":1234,"completed":true}).to_string());
    f.child.metadata_version += 1;
    f.child.set_last_run_status("completed");
    f.child.messages.push(bamboo_domain::Message::assistant(
        "saved result bytes",
        None,
    ));
    f.storage.save_session(&f.child).await.unwrap();
    let Fixture {
        dir,
        service,
        storage,
        child,
        ..
    } = f;
    let binding = service.published().unwrap().1.binding;
    drop(service);
    let service = TicketService::open(dir.path().join("tickets"), binding).unwrap();
    let receipt = checkpoint_ticket_result(&service, storage.as_ref(), &child, "host-run")
        .await
        .unwrap()
        .unwrap();
    let snapshot = service.published().unwrap().1;
    let submission = &snapshot.submissions[&receipt.ids["submission"]];
    assert!(!submission.stale);
    let assignment = &snapshot.assignments[&submission.assignment_id];
    assert!(assignment.process_stopped);
    assert_eq!(
        snapshot.tickets[&submission.work_id].state,
        WorkState::Submitted
    );
    assert!(
        crate::ticket_worker_plan::TicketWorkerPlan::from_runtime_receipt(
            Arc::new(service),
            &assignment.id
        )
        .is_err()
    );
}

#[tokio::test]
async fn exact_handoff_keeps_plan_and_scoped_reads_separate_from_artifact_claims() {
    use bamboo_domain::{FunctionCall, Message, ToolCall};
    use bamboo_orchestration::handoff::project;
    use bamboo_tickets::{LocalStep, StepStatus};
    use serde_json::json;

    for with_plan in [true, false] {
        let mut f = Fixture::new().await;
        let _registration = f
            .runtime
            .router
            .register_run(&f.child.id, "handoff-run")
            .await
            .unwrap();
        admit_ticket_run(&f.service, &f.runtime, &mut f.child, "handoff-run")
            .await
            .unwrap();
        let worker = Authority::from_verified_host(
            f.spec.binding.clone(),
            Principal::Worker {
                assignment_id: f.spec.assignment_id.clone(),
                generation: f.spec.generation,
                run_id: "handoff-run".into(),
                session_id: f.child.id.clone(),
            },
        );
        if with_plan {
            execute_runtime_command(
                &f.service,
                &worker,
                "worker-plan",
                vec![Operation::ReplacePlan {
                    assignment_id: f.spec.assignment_id.clone(),
                    expected_plan_revision: 0,
                    steps: vec![LocalStep {
                        id: "check".into(),
                        parent: None,
                        title: "Verify source digest".into(),
                        completed: false,
                        status: Some(StepStatus::InProgress),
                    }],
                }],
            )
            .unwrap();
        }
        let recorded_hash = content_hash(b"recorded source");
        let wrong_hash = content_hash(b"different source");
        f.child.messages.push(Message::assistant(
            "",
            Some(vec![ToolCall {
                id: "read-source".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "Read".into(),
                    arguments: json!({"file_path":"src/example.rs"}).to_string(),
                },
            }]),
        ));
        let read = Message::tool_result(
            "read-source",
            json!({
                "content":"recorded", "sha256":recorded_hash, "artifact":null,
                "page":{"offset_bytes":0,"end_offset_bytes":8,"total_bytes":15,
                    "start_line":1,"end_line":1,"next_offset_bytes":8,"eof":false}
            })
            .to_string(),
        );
        let read_id = read.id.clone();
        f.child.messages.push(read);
        let output = Message::assistant(format!("Source digest: {wrong_hash}"), None);
        let output_id = output.id.clone();
        let artifact_hash = content_hash(output.content.as_bytes());
        f.child.messages.push(output);
        f.child.set_last_run_status("completed");
        save_owned_stop_fixture(&mut f.child, true);
        f.storage.save_session(&f.child).await.unwrap();
        let submission_id =
            checkpoint_ticket_result(&f.service, f.storage.as_ref(), &f.child, "handoff-run")
                .await
                .unwrap()
                .unwrap()
                .ids["submission"]
                .clone();
        let supervisor = Authority::from_verified_host(
            f.spec.binding.clone(),
            Principal::Supervisor {
                session_id: f.supervisor.id.clone(),
            },
        );
        let (before, _) = f.service.published().unwrap();
        let facts = f
            .service
            .work_submission_facts(&supervisor, &f.spec.work_id, &submission_id, Some(&before))
            .unwrap();
        let session = load_handoff_session(f.storage.as_ref(), &facts.data)
            .await
            .unwrap()
            .unwrap();
        let path = Some("src/example.rs");
        let view = project(&facts, Some(&session), path, 4096).unwrap();
        assert_eq!(view["work_state"], "submitted");
        assert_eq!(view["accepted"], false);
        assert_eq!(view["process_stopped"], true);
        assert_eq!(view["committed_plan"]["revision"], u64::from(with_plan));
        if with_plan {
            assert_eq!(view["committed_plan"]["steps"][0]["status"], "in_progress");
        } else {
            assert_eq!(view["committed_plan"]["steps"], json!([]));
        }
        assert_eq!(view["terminal_message"]["message_id"], output_id);
        assert_eq!(view["artifacts"][0]["sha256"], artifact_hash);
        assert_eq!(view["source_reads"]["records"][0]["message_id"], read_id);
        assert_eq!(view["source_reads"]["records"][0]["sha256"], recorded_hash);
        assert_eq!(view["source_reads"]["records"][0]["page"]["eof"], false);
        assert_ne!(view["source_reads"]["records"][0]["sha256"], wrong_hash);
        assert!(matches!(
            project(&facts, Some(&session), path, 128),
            Err(Error::ContextBudgetExceeded)
        ));
        let missing = project(&facts, None, path, 4096).unwrap();
        assert_eq!(missing["terminal_message"], json!(null));
        assert_eq!(
            missing["source_reads"]["status"],
            "execution_evidence_unavailable"
        );
        assert!(f
            .service
            .work_submission_facts(&supervisor, "other-work", &submission_id, None)
            .is_err());
        assert!(matches!(
            f.service
                .work_submission_facts(&worker, &f.spec.work_id, &submission_id, None),
            Err(Error::ScopeDenied(_))
        ));
        assert_eq!(f.service.published().unwrap().0, before);
    }
}

struct Fixture {
    dir: tempfile::TempDir,
    service: Arc<TicketService>,
    storage: Arc<SessionStoreV2>,
    runtime: SessionInboxRuntimeBinding,
    supervisor: Session,
    spec: DispatchSpec,
    key: String,
    child: Session,
}

#[tokio::test]
async fn terminal_without_stop_checkpoint_retains_assignment_until_exact_proof_recovers() {
    for status in ["completed", "error", "timeout", "cancelled", "skipped"] {
        let mut f = Fixture::new().await;
        let _registration = f
            .runtime
            .router
            .register_run(&f.child.id, "host-run")
            .await
            .unwrap();
        admit_ticket_run(&f.service, &f.runtime, &mut f.child, "host-run")
            .await
            .unwrap();
        let receipt = read_dispatch(&f.child).unwrap().unwrap().receipt.unwrap();
        f.child.set_last_run_status(status);
        f.child
            .messages
            .push(bamboo_domain::Message::assistant("durable result", None));
        f.storage.save_session(&f.child).await.unwrap();
        let before = f.service.published().unwrap();
        assert!(
            matches!(
                checkpoint_ticket_result(&f.service, f.storage.as_ref(), &f.child, "host-run")
                    .await,
                Err(Error::AuthorityUnavailable(_))
            ),
            "{status}"
        );
        assert_eq!(
            bamboo_tickets::canonical_bytes(&f.service.published().unwrap()).unwrap(),
            bamboo_tickets::canonical_bytes(&before).unwrap()
        );
        assert_eq!(
            before.1.tickets[&f.spec.work_id]
                .active_assignment
                .as_deref(),
            Some(f.spec.assignment_id.as_str())
        );
        f.child.metadata.insert(TICKET_OWNED_STOP_KEY.into(), serde_json::json!({
            "receipt": receipt, "child_birth": f.child.created_at, "pid":1234, "completed": status == "completed"
        }).to_string());
        f.child.metadata_version += 1;
        f.storage.save_session(&f.child).await.unwrap();
        let recovered =
            checkpoint_ticket_result(&f.service, f.storage.as_ref(), &f.child, "host-run")
                .await
                .unwrap();
        assert_eq!(recovered.is_some(), status == "completed");
        assert!(
            f.service.published().unwrap().1.assignments[&f.spec.assignment_id].process_stopped
        );
        let after = f.service.published().unwrap();
        assert_eq!(
            checkpoint_ticket_result(&f.service, f.storage.as_ref(), &f.child, "host-run")
                .await
                .unwrap(),
            recovered
        );
        assert_eq!(
            bamboo_tickets::canonical_bytes(&f.service.published().unwrap()).unwrap(),
            bamboo_tickets::canonical_bytes(&after).unwrap()
        );
    }
}

#[tokio::test]
async fn ticket_unsuccessful_terminal_checkpoints_recover_stop_without_submission() {
    for status in ["error", "cancelled", "timeout", "skipped"] {
        let mut f = Fixture::new().await;
        let _registration = f
            .runtime
            .router
            .register_run(&f.child.id, "host-run")
            .await
            .unwrap();
        admit_ticket_run(&f.service, &f.runtime, &mut f.child, "host-run")
            .await
            .unwrap();
        let receipt = read_dispatch(&f.child).unwrap().unwrap().receipt.unwrap();
        f.child.metadata.insert(
            TICKET_OWNED_STOP_KEY.into(),
            serde_json::json!({
                "receipt":receipt, "child_birth":f.child.created_at, "pid":1234, "completed":false
            })
            .to_string(),
        );
        f.child.metadata_version += 1;
        f.child.set_last_run_status(status);
        f.storage.save_session(&f.child).await.unwrap();
        let Fixture {
            dir,
            service,
            storage,
            child,
            spec,
            ..
        } = f;
        let binding = service.published().unwrap().1.binding;
        drop(service);
        let service = TicketService::open(dir.path().join("tickets"), binding).unwrap();
        assert!(!service.published().unwrap().1.assignments[&spec.assignment_id].process_stopped);
        assert!(
            checkpoint_ticket_result(&service, storage.as_ref(), &child, "host-run")
                .await
                .unwrap()
                .is_none()
        );
        let snapshot = service.published().unwrap().1;
        assert!(
            snapshot.assignments[&spec.assignment_id].process_stopped,
            "{status}"
        );
        assert!(snapshot.submissions.is_empty());
        checkpoint_ticket_result(&service, storage.as_ref(), &child, "host-run")
            .await
            .unwrap();
        assert_eq!(service.published().unwrap().1.seq, snapshot.seq);
    }
}

#[tokio::test]
async fn ticket_unsuccessful_terminal_without_exact_stop_proof_keeps_quarantine() {
    for corrupt in ["absent", "run", "birth", "pid"] {
        let mut f = Fixture::new().await;
        let _registration = f
            .runtime
            .router
            .register_run(&f.child.id, "host-run")
            .await
            .unwrap();
        admit_ticket_run(&f.service, &f.runtime, &mut f.child, "host-run")
            .await
            .unwrap();
        let receipt = read_dispatch(&f.child).unwrap().unwrap().receipt.unwrap();
        let mut proof = serde_json::json!({"receipt":receipt,"child_birth":f.child.created_at,"pid":1234,"completed":false});
        match corrupt {
            "run" => proof["receipt"]["run_id"] = serde_json::json!("another-run"),
            "birth" => {
                proof["child_birth"] =
                    serde_json::json!(f.child.created_at - chrono::Duration::seconds(1))
            }
            "pid" => proof["pid"] = serde_json::json!(0),
            _ => {}
        }
        if corrupt != "absent" {
            f.child
                .metadata
                .insert(TICKET_OWNED_STOP_KEY.into(), proof.to_string());
        }
        f.child.set_last_run_status("error");
        f.storage.save_session(&f.child).await.unwrap();
        let before = f.service.published().unwrap().1;
        let result =
            checkpoint_ticket_result(&f.service, f.storage.as_ref(), &f.child, "host-run").await;
        if corrupt == "absent" {
            assert!(matches!(result, Err(Error::AuthorityUnavailable(_))));
        } else {
            assert!(matches!(result, Err(Error::ScopeDenied(_))));
        }
        let after = f.service.published().unwrap().1;
        assert!(!after.assignments[&f.spec.assignment_id].process_stopped);
        assert!(after.submissions.is_empty());
        assert_eq!(after.seq, before.seq);
    }
}

#[tokio::test]
async fn only_canonical_ticket_child_of_the_current_supervisor_avoids_orphan_wait() {
    let f = Fixture::new().await;
    assert!(is_independent_ticket_child(f.storage.as_ref(), &f.supervisor, &f.child.id).await);
    let mut current = f.supervisor.clone();
    for ultra in [false, true, false, true] {
        current.set_root_orchestration_only(ultra).unwrap();
        f.storage.save_session(&current).await.unwrap();
        assert!(
            is_independent_ticket_child(f.storage.as_ref(), &f.supervisor, &f.child.id).await,
            "independent Work ownership survives a parent thinking-mode change"
        );
    }
    let ordinary = Session::new_child_of("ordinary", &f.supervisor, "model", "ordinary");
    f.storage.save_session(&ordinary).await.unwrap();
    assert!(!is_independent_ticket_child(f.storage.as_ref(), &f.supervisor, &ordinary.id).await);
    let mut ordinary_parent = f.supervisor.clone();
    ordinary_parent.authority_identity =
        Session::new("ordinary-parent", "model").authority_identity;
    assert!(!is_independent_ticket_child(f.storage.as_ref(), &ordinary_parent, &f.child.id).await);
    let mut old_parent = f.supervisor.clone();
    old_parent.created_at -= chrono::Duration::seconds(1);
    assert!(!is_independent_ticket_child(f.storage.as_ref(), &old_parent, &f.child.id).await);
    let mut forged = f.supervisor.clone();
    forged.authority_identity = SessionAuthorityIdentity::Supervisor {
        incarnation_id: uuid::Uuid::new_v4(),
    };
    assert!(!is_independent_ticket_child(f.storage.as_ref(), &forged, &f.child.id).await);
    let mut changed = f.child.clone();
    changed.metadata.insert(
        crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY.into(),
        "sibling".into(),
    );
    f.storage.save_session(&changed).await.unwrap();
    assert!(!is_independent_ticket_child(f.storage.as_ref(), &f.supervisor, &f.child.id).await);
    changed
        .metadata
        .insert(TICKET_DISPATCH_KEY.into(), "not a Host binding".into());
    f.storage.save_session(&changed).await.unwrap();
    assert!(!is_independent_ticket_child(f.storage.as_ref(), &f.supervisor, &f.child.id).await);
}

impl Fixture {
    async fn new() -> Self {
        Self::with_project(false).await
    }

    async fn with_project(project: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let workspace = if project {
            let repo = dir.path().join("repo");
            std::fs::create_dir(&repo).unwrap();
            let git = |args: &[&str]| {
                let output = std::process::Command::new("git")
                    .arg("-C")
                    .arg(&repo)
                    .args([
                        "-c",
                        "core.hooksPath=/dev/null",
                        "-c",
                        "commit.gpgsign=false",
                    ])
                    .args(args)
                    .output()
                    .unwrap();
                assert!(
                    output.status.success(),
                    "{}",
                    String::from_utf8_lossy(&output.stderr)
                );
                String::from_utf8(output.stdout).unwrap().trim().to_owned()
            };
            git(&["init", "-b", "fixture"]);
            git(&[
                "-c",
                "user.name=Budget fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "commit",
                "--allow-empty",
                "-m",
                "fixture",
            ]);
            let base_commit = git(&["rev-parse", "HEAD"]);
            let worktree = dir.path().join("worktree");
            git(&[
                "worktree",
                "add",
                "-b",
                "budget-work",
                worktree.to_str().unwrap(),
                &base_commit,
            ]);
            let worktree = worktree
                .canonicalize()
                .unwrap()
                .to_string_lossy()
                .into_owned();
            Some(bamboo_tickets::ExecutionWorkspace {
                repo: repo.canonicalize().unwrap().to_string_lossy().into_owned(),
                base_commit,
                branch: "budget-work".into(),
                worktree: worktree.clone(),
                write_roots: vec![worktree.clone()],
                claims: BTreeSet::from([format!("worktree:{worktree}")]),
            })
        } else {
            None
        };
        let storage = Arc::new(SessionStoreV2::new(dir.path().join("host")).await.unwrap());
        storage
            .get_or_create_default_supervisor("fixture-model")
            .await
            .unwrap();
        let mut supervisor = storage
            .load_root_authority(DEFAULT_SUPERVISOR_SESSION_ID)
            .await
            .unwrap()
            .unwrap();
        supervisor.set_root_orchestration_only(true).unwrap();
        storage.save_session(&supervisor).await.unwrap();
        let (binding, supervisor) = verified_scope_binding(storage.as_ref(), &supervisor.id)
            .await
            .unwrap();
        let service =
            Arc::new(TicketService::open(dir.path().join("tickets"), binding.clone()).unwrap());
        let authority = Authority::from_verified_host(
            binding,
            Principal::Supervisor {
                session_id: supervisor.id.clone(),
            },
        );
        let mut operations = vec![Operation::Create {
            temp_id: "work".into(),
            kind: TicketKind::Work,
            parent: None,
            depends_on: BTreeSet::new(),
            contract: Contract {
                title: "Own work".into(),
                objective: "One result".into(),
                constraints: vec!["Root private".into()],
                acceptance: vec!["Exact evidence".into()],
                user_acceptance_required: true,
                allowed_tools: BTreeSet::from(["Task".into()]),
            },
        }];
        if project {
            let contract = match &operations[0] {
                Operation::Create { contract, .. } => contract.clone(),
                _ => unreachable!(),
            };
            operations.push(Operation::AssociateProject {
                ticket_id: "work".into(),
                project_id: "budget-fixture-project".parse().unwrap(),
            });
            operations.push(Operation::SetProjectContext {
                work_id: "work".into(),
                context: bamboo_tickets::ProjectContextSnapshot {
                    project_id: "budget-fixture-project".parse().unwrap(),
                    project_revision: 1,
                    resource_revision: 1,
                    workspace_binding: bamboo_domain::WorkspaceBinding {
                        path: workspace.as_ref().unwrap().repo.clone(),
                        label: None,
                        git_common_dir: None,
                    },
                    contract_revision: 1,
                    contract,
                    sources: Default::default(),
                },
            });
        }
        operations.extend([
            Operation::Ready {
                work_id: "work".into(),
            },
            Operation::Start {
                work_id: "work".into(),
                temp_id: "assignment".into(),
                workspace,
            },
        ]);
        let command = service
            .prepare_command(&authority, "create", operations)
            .unwrap();
        let receipt = service.execute(&authority, &command).unwrap();
        let snapshot = service.published().unwrap().1;
        let key = snapshot.assignments[&receipt.ids["assignment"]]
            .dispatch_key
            .clone();
        let spec = snapshot.intents[&key].immutable_spec.clone();
        let dispatch = dispatch_binding(&service, &key, &spec).unwrap();
        let mut child = Session::new_child_of(
            ticket_child_id(&key),
            &supervisor,
            "fixture-model",
            "Ticket child",
        );
        child.metadata.insert(
            TICKET_DISPATCH_KEY.into(),
            serde_json::to_string(&dispatch).unwrap(),
        );
        child.metadata.insert(
            crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY.into(),
            spec.assignment_id.clone(),
        );
        child.set_last_run_status("pending");
        child.advance_child_launch_generation().unwrap();
        storage.save_session(&child).await.unwrap();
        let persistence = Arc::new(LockedSessionStore::new(storage.clone()));
        let inbox = Arc::new(FileSessionInbox::new(
            storage.clone(),
            SessionInboxLimits::default(),
        ));
        let router = crate::SessionActivationRouter::new();
        router.set_inbox(inbox.clone());
        let runtime = SessionInboxRuntimeBinding {
            router,
            inbox,
            storage: storage.clone(),
            persistence: persistence.clone(),
            parent_question_lock: Some(persistence),
        };
        Self {
            dir,
            service,
            storage,
            runtime,
            supervisor,
            spec,
            key,
            child,
        }
    }
}

#[tokio::test]
async fn ticket_attempt_pages_keep_the_pending_assignment_separate_after_a_new_start() {
    use bamboo_orchestration::ticket_links::attempts;
    let f = Fixture::new().await;
    let mut snapshot = f.service.published().unwrap().1;
    let mut ticket = snapshot.tickets[&f.spec.work_id].clone();
    let mut active = snapshot
        .assignments
        .remove(ticket.active_assignment.as_ref().unwrap())
        .unwrap();
    for generation in 1..=11 {
        active.id = format!("attempt-{generation}");
        active.generation = generation;
        snapshot
            .assignments
            .insert(active.id.clone(), active.clone());
    }
    ticket.active_assignment = Some(active.id.clone());
    let first = attempts(&snapshot, &ticket, None);
    assert_eq!(first.current.unwrap().generation, 11);
    assert!(first.current.unwrap().runtime.is_none());
    assert_eq!(
        first
            .history
            .iter()
            .map(|a| a.generation)
            .collect::<Vec<_>>(),
        [10, 9, 8, 7, 6, 5, 4, 3]
    );
    let cursor = first.next_before_generation;
    assert_eq!(cursor, Some(3));
    active.id = "attempt-12".into();
    active.generation = 12;
    ticket.active_assignment = Some(active.id.clone());
    snapshot.assignments.insert(active.id.clone(), active);
    let next = attempts(&snapshot, &ticket, cursor);
    assert_eq!(next.current.unwrap().generation, 12);
    assert_eq!(
        next.history
            .iter()
            .map(|a| a.generation)
            .collect::<Vec<_>>(),
        [2, 1]
    );
    assert_eq!(next.next_before_generation, None);
}

#[tokio::test]
async fn ticket_links_require_the_admitted_child_not_a_name_or_replacement() {
    let mut f = Fixture::new().await;
    let pending = f.service.published().unwrap().1;
    assert!(links::session_link(&pending, &f.child).is_none());
    let _registration = f
        .runtime
        .router
        .register_run(&f.child.id, "ticket-run")
        .await
        .unwrap();
    admit_ticket_run(&f.service, &f.runtime, &mut f.child, "ticket-run")
        .await
        .unwrap();
    let snapshot = f.service.published().unwrap().1;
    let link = links::session_link(&snapshot, &f.child).unwrap();
    assert_eq!(link.ticket_id, f.spec.work_id);
    assert_eq!(link.execution_kind, links::ExecutionKind::TicketChild);
    assert_eq!(link.run_id, "ticket-run");
    assert!(link.is_current);
    let ordinary = Session::new_child_of("helper", &f.supervisor, "fixture-model", "Ticket child");
    assert!(links::session_link(&snapshot, &ordinary).is_none());
    let mut wrong = f.child.clone();
    wrong.created_at += chrono::Duration::seconds(1);
    assert!(links::session_link(&snapshot, &wrong).is_none());
    let mut wrong = f.child.clone();
    wrong.parent_session_id = Some("other".into());
    assert!(links::session_link(&snapshot, &wrong).is_none());
    let mut wrong = snapshot.clone();
    wrong
        .assignments
        .get_mut(&link.assignment_id)
        .unwrap()
        .runtime
        .as_mut()
        .unwrap()
        .run_id = "new-run".into();
    assert!(links::session_link(&wrong, &f.child).is_none());
    let mut wrong = snapshot.clone();
    wrong.binding.binding_revision += 1;
    assert!(links::session_link(&wrong, &f.child).is_none());
    f.child
        .metadata
        .insert(TICKET_DISPATCH_KEY.into(), "not-json".into());
    assert!(links::session_link(&snapshot, &f.child).is_none());
}

#[tokio::test]
async fn canonical_activation_receipt_is_stable_queryable_and_fenced_after_restart() {
    let mut f = Fixture::new().await;
    assert!(matches!(
        query_dispatch(f.storage.as_ref(), &f.service, &f.key, &f.spec)
            .await
            .unwrap(),
        DispatchObservation::Pending { .. }
    ));
    let mut changed = f.spec.clone();
    changed.contract.objective = "Different".into();
    assert!(matches!(
        query_dispatch(f.storage.as_ref(), &f.service, &f.key, &changed).await,
        Err(Error::IdempotencyConflict)
    ));
    assert!(
        admit_ticket_run(&f.service, &f.runtime, &mut f.child, "forged")
            .await
            .is_err()
    );
    let registration = f
        .runtime
        .router
        .register_run(&f.child.id, "host-run")
        .await
        .unwrap();
    admit_ticket_run(&f.service, &f.runtime, &mut f.child, "host-run")
        .await
        .unwrap();
    let snapshot = f.service.published().unwrap().1;
    let receipt = snapshot.assignments[&f.spec.assignment_id]
        .runtime
        .clone()
        .unwrap();
    assert_eq!(receipt.run_id, "host-run");
    assert_eq!(receipt.session_id, ticket_child_id(&f.key));
    let seq = snapshot.seq;
    admit_ticket_run(&f.service, &f.runtime, &mut f.child, "host-run")
        .await
        .unwrap();
    assert_eq!(f.service.published().unwrap().1.seq, seq);
    assert!(
        matches!(query_dispatch(f.storage.as_ref(), &f.service, &f.key, &f.spec).await.unwrap(), DispatchObservation::Admitted { receipt:ref r } if r == &receipt)
    );
    let canonical = f
        .storage
        .load_runtime_control_plane(&f.child.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        read_dispatch(&canonical).unwrap().unwrap().receipt,
        Some(receipt.clone())
    );
    drop(registration);
    let binding = f.spec.binding.clone();
    drop(f.service);
    let restarted = Arc::new(TicketService::open(f.dir.path().join("tickets"), binding).unwrap());
    // Existing Session boot reconciliation uses an error display status for
    // an abandoned runner. It is not a physical-stop/effect receipt.
    f.child.set_last_run_status("error");
    f.storage.save_session(&f.child).await.unwrap();
    assert!(
        matches!(query_dispatch(f.storage.as_ref(), &restarted, &f.key, &f.spec).await.unwrap(), DispatchObservation::OutcomeUnknown { receipt:Some(ref r), .. } if r == &receipt)
    );
    assert!(
        admit_ticket_run(&restarted, &f.runtime, &mut f.child, "new-run")
            .await
            .is_err()
    );
    assert_eq!(
        restarted.published().unwrap().1.assignments[&f.spec.assignment_id].state,
        AssignmentState::OutcomeUnknown
    );
}

#[tokio::test]
async fn canonical_completion_submits_exact_output_once_and_requires_user_acceptance() {
    let mut f = Fixture::new().await;
    let _registration = f
        .runtime
        .router
        .register_run(&f.child.id, "host-run")
        .await
        .unwrap();
    admit_ticket_run(&f.service, &f.runtime, &mut f.child, "host-run")
        .await
        .unwrap();
    f.child.add_message(bamboo_domain::Message::assistant(
        "Verified final output",
        None,
    ));
    f.child.set_last_run_status("completed");
    assert!(
        checkpoint_ticket_result(&f.service, f.storage.as_ref(), &f.child, "host-run")
            .await
            .unwrap()
            .is_none(),
        "unsaved Worker output is not a canonical result"
    );
    f.storage.save_session(&f.child).await.unwrap();
    assert!(
        checkpoint_ticket_result(&f.service, f.storage.as_ref(), &f.child, "forged-run")
            .await
            .is_err()
    );
    save_owned_stop_fixture(&mut f.child, true);
    f.storage.save_session(&f.child).await.unwrap();
    let receipt = checkpoint_ticket_result(&f.service, f.storage.as_ref(), &f.child, "host-run")
        .await
        .unwrap()
        .unwrap();
    let state = f.service.published().unwrap().1;
    let submission = &state.submissions[&receipt.ids["submission"]];
    assert!(!submission.stale);
    assert_eq!(submission.generation, f.spec.generation);
    assert_eq!(state.tickets[&f.spec.work_id].state, WorkState::Submitted);
    assert!(state.tickets[&f.spec.work_id].accepted_submission.is_none());
    let user = Authority::from_verified_host(
        f.spec.binding.clone(),
        Principal::User {
            user_id: "fixture-user".into(),
        },
    );
    assert_eq!(
        f.service
            .read_artifact(&user, &submission.artifacts[0], 65536)
            .unwrap(),
        b"Verified final output"
    );
    let seq = state.seq;
    assert_eq!(
        checkpoint_ticket_result(&f.service, f.storage.as_ref(), &f.child, "host-run")
            .await
            .unwrap()
            .unwrap(),
        receipt
    );
    assert_eq!(f.service.published().unwrap().1.seq, seq);
    execute_runtime_command(
        &f.service,
        &user,
        "accept-exact-result",
        vec![Operation::Accept {
            work_id: f.spec.work_id.clone(),
            submission_id: submission.id.clone(),
            evidence: vec!["User verified this exact output".into()],
        }],
    )
    .unwrap();
    assert_eq!(
        f.service.published().unwrap().1.tickets[&f.spec.work_id].state,
        WorkState::Accepted
    );
}

#[tokio::test]
async fn late_canonical_output_is_archived_without_reversing_cancel() {
    let mut f = Fixture::new().await;
    let _registration = f
        .runtime
        .router
        .register_run(&f.child.id, "host-run")
        .await
        .unwrap();
    admit_ticket_run(&f.service, &f.runtime, &mut f.child, "host-run")
        .await
        .unwrap();
    let supervisor = Authority::from_verified_host(
        f.spec.binding.clone(),
        Principal::Supervisor {
            session_id: f.supervisor.id.clone(),
        },
    );
    execute_runtime_command(
        &f.service,
        &supervisor,
        "cancel",
        vec![Operation::Cancel {
            work_id: f.spec.work_id.clone(),
        }],
    )
    .unwrap();
    f.child.add_message(bamboo_domain::Message::assistant(
        "Late original output",
        None,
    ));
    f.child.set_last_run_status("completed");
    save_owned_stop_fixture(&mut f.child, true);
    f.storage.save_session(&f.child).await.unwrap();
    let receipt = checkpoint_ticket_result(&f.service, f.storage.as_ref(), &f.child, "host-run")
        .await
        .unwrap()
        .unwrap();
    let snapshot = f.service.published().unwrap().1;
    assert!(snapshot.submissions[&receipt.ids["submission"]].stale);
    assert_eq!(
        snapshot.tickets[&f.spec.work_id].state,
        WorkState::Cancelled
    );
    assert!(snapshot.tickets[&f.spec.work_id]
        .current_submission
        .is_none());
}

#[tokio::test]
async fn prepared_receipt_survives_ticket_publication_failure_and_no_run_is_authorized() {
    let mut f = Fixture::new().await;
    let _registration = f
        .runtime
        .router
        .register_run(&f.child.id, "host-run")
        .await
        .unwrap();
    f.service.set_publication_fault(Some(Arc::new(|point| {
        if point == FaultPoint::BeforeHeadRename {
            Err(std::io::Error::other("injected disk full"))
        } else {
            Ok(())
        }
    })));
    assert!(
        admit_ticket_run(&f.service, &f.runtime, &mut f.child, "host-run")
            .await
            .is_err()
    );
    assert!(
        crate::ticket_worker_plan::TicketWorkerPlan::from_runtime_receipt(
            f.service.clone(),
            &f.spec.assignment_id
        )
        .is_err()
    );
    assert!(matches!(
        query_dispatch(f.storage.as_ref(), &f.service, &f.key, &f.spec)
            .await
            .unwrap(),
        DispatchObservation::OutcomeUnknown {
            receipt: Some(_),
            ..
        }
    ));
    f.service.set_publication_fault(None);
    // Same live owner can complete the pre-Run boundary after a confirmed
    // pre-HEAD failure. It must reuse the prepared Runtime receipt.
    admit_ticket_run(&f.service, &f.runtime, &mut f.child, "host-run")
        .await
        .unwrap();
    let old = f.child.clone();
    f.child.metadata.remove(TICKET_DISPATCH_KEY);
    f.child.metadata_version = old.metadata_version.saturating_sub(1);
    f.runtime
        .parent_question_lock
        .as_ref()
        .unwrap()
        .merge_save_runtime(&mut f.child)
        .await
        .unwrap();
    assert_eq!(
        read_dispatch(&f.child).unwrap(),
        read_dispatch(&old).unwrap()
    );
    let root = f
        .storage
        .load_root_authority(&f.supervisor.id)
        .await
        .unwrap()
        .unwrap();
    assert!(root.task_list.is_none());
    assert!(root.messages.is_empty());
}

#[path = "local_task_stop_tests.rs"]
mod local_task_stop_tests;
