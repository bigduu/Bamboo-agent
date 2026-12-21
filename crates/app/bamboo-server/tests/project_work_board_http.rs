use actix_web::{http::StatusCode, web};
use bamboo_server::AppState;

#[actix_web::test]
async fn owner_can_inspect_and_dismiss_an_exact_chat_without_replacing_saved_work() {
    use actix_web::{http::Method, test, App};
    use bamboo_server::app_state::ticket_application::TicketApplication;
    use bamboo_tickets::{HumanIngressRecord, Principal, VerifiedUserIngress};
    use serde_json::{json, Value};
    use std::sync::Arc;

    let root = tempfile::tempdir().unwrap();
    let mut state = AppState::new_with_memory_store(
        root.path().to_path_buf(),
        bamboo_memory::memory_store::MemoryStore::new(root.path().join("jiandu")),
    )
    .await
    .unwrap();
    *state.config.write().await = serde_json::from_value(json!({
        "provider":"openai","features":{"ticket_mutation":true,"ticket_dispatch":true},
        "providers":{"openai":{"api_key":"fixture","model":"fixture-model"}}
    }))
    .unwrap();
    state.tickets = Arc::new(
        TicketApplication::open(root.path(), state.storage.clone(), state.config.clone()).await,
    );
    let (service, owner) = state
        .tickets
        .authority(Principal::User {
            user_id: "host-owner".into(),
        })
        .await
        .unwrap();
    for (seq, id, text) in [(1, "hello", "Hello there"), (2, "draft", "Create a draft")] {
        let input = VerifiedUserIngress::from_verified_host(
            id.into(),
            HumanIngressRecord {
                user_id: "host-owner".into(),
                source_ingress_seq: seq,
                text: text.into(),
                thread_id: None,
                in_reply_to: None,
                correlation_id: None,
            },
        )
        .unwrap();
        service.register_user_ingress(&owner, &input).unwrap();
    }
    let proposal = serde_json::from_value(json!({"groups":[{
        "group_id":"create","item_ids":["report"],"source_quote":"Create a draft",
        "clarification":null,"operations":[{"op":"create","temp_id":"report","kind":"work",
            "parent":null,"depends_on":[],"contract":{"title":"Report","objective":"A short report",
            "constraints":[],"acceptance":["Report included"],"user_acceptance_required":true,
            "allowed_tools":["Task"]}}]
    }]}))
    .unwrap();
    service
        .save_message_proposal(&owner, "draft", &proposal)
        .unwrap();
    let before = service.published().unwrap();
    let binding = before.1.binding;
    let body = json!({"binding":binding});
    let state = web::Data::new(state);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let request = |method, uri: &str, local, body: Option<&Value>| {
        let peer = if local {
            "127.0.0.1:5700"
        } else {
            "203.0.113.1:5700"
        };
        let request = test::TestRequest::default()
            .method(method)
            .uri(uri)
            .peer_addr(peer.parse().unwrap());
        match body {
            Some(body) => request.set_json(body).to_request(),
            None => request.to_request(),
        }
    };
    let scope = "/api/v1/tickets/scope";
    let preview = "/api/v1/tickets/ingress/hello";
    let dismiss = "/api/v1/tickets/ingress/hello/dismiss";
    let status: Value =
        test::call_and_read_body_json(&app, request(Method::GET, scope, true, None)).await;
    assert_eq!(status["mutation_enabled"], true);
    assert_eq!(status["dispatch_enabled"], true);
    assert_eq!(status["health"], "writable");
    assert_eq!(
        status["overview"]["data"]["pending_ingress"],
        json!({"count":2,"oldest":{"message_id":"hello","proposal_saved":false}})
    );
    assert!(!status.to_string().contains("Hello there"));
    let denied_preview = test::call_service(&app, request(Method::GET, preview, false, None)).await;
    let denied_dismiss =
        test::call_service(&app, request(Method::POST, dismiss, false, Some(&body))).await;
    assert_eq!(denied_preview.status(), StatusCode::FORBIDDEN);
    assert_eq!(denied_dismiss.status(), StatusCode::FORBIDDEN);
    let message: Value =
        test::call_and_read_body_json(&app, request(Method::GET, preview, true, None)).await;
    assert_eq!(
        message,
        json!({"message_id":"hello","text":"Hello there","proposal_saved":false})
    );

    let mut stale = body.clone();
    stale["binding"]["binding_revision"] = (binding.binding_revision + 1).into();
    let stale = test::call_service(&app, request(Method::POST, dismiss, true, Some(&stale))).await;
    assert_eq!(stale.status(), StatusCode::FORBIDDEN);
    let saved = test::call_service(
        &app,
        request(
            Method::POST,
            "/api/v1/tickets/ingress/draft/dismiss",
            true,
            Some(&body),
        ),
    )
    .await;
    assert_eq!(saved.status(), StatusCode::CONFLICT);
    assert_eq!(service.published().unwrap().0, before.0);

    let confirmed: Value =
        test::call_and_read_body_json(&app, request(Method::POST, dismiss, true, Some(&body)))
            .await;
    assert_eq!(confirmed, json!({"message_id":"hello"}));
    let after = service.published().unwrap();
    assert_eq!(
        after.1.resolutions["hello"]
            .proposal
            .as_ref()
            .unwrap()
            .groups
            .len(),
        0
    );
    assert_eq!(
        after.1.resolutions["draft"].proposal_hash,
        before.1.resolutions["draft"].proposal_hash
    );
    assert!(after.1.tickets.is_empty());
    let replay: Value =
        test::call_and_read_body_json(&app, request(Method::POST, dismiss, true, Some(&body)))
            .await;
    assert_eq!(replay, confirmed);
    assert_eq!(service.published().unwrap().0, after.0);
    let status: Value =
        test::call_and_read_body_json(&app, request(Method::GET, scope, true, None)).await;
    assert_eq!(
        status["overview"]["data"]["pending_ingress"],
        json!({"count":1,"oldest":{"message_id":"draft","proposal_saved":true}})
    );
}

#[actix_web::test]
async fn review_semantic_project_preflight_precedes_intent_and_membership_publication() {
    use bamboo_domain::WorkspaceBinding;
    use bamboo_tickets::*;
    use std::{
        collections::{BTreeMap, BTreeSet},
        path::Path,
        sync::Arc,
    };

    fn git(path: &Path, args: &[&str]) -> String {
        let result = std::process::Command::new("git")
            .arg("-C")
            .arg(path)
            .args(args)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        String::from_utf8(result.stdout).unwrap().trim().into()
    }
    fn workspace(root: &Path) -> ExecutionWorkspace {
        let repo = root.join("repo");
        std::fs::create_dir(&repo).unwrap();
        git(&repo, &["init", "-b", "fixture"]);
        std::fs::write(repo.join("fixture.txt"), "fixture\n").unwrap();
        git(&repo, &["add", "fixture.txt"]);
        git(
            &repo,
            &[
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "-c",
                "commit.gpgsign=false",
                "commit",
                "-m",
                "fixture",
            ],
        );
        let base = git(&repo, &["rev-parse", "HEAD"]);
        let checkout = root.join("worktree");
        git(
            &repo,
            &[
                "worktree",
                "add",
                "-b",
                "ticket-fixture",
                checkout.to_str().unwrap(),
                &base,
            ],
        );
        let checkout = checkout
            .canonicalize()
            .unwrap()
            .to_string_lossy()
            .into_owned();
        ExecutionWorkspace {
            repo: repo.canonicalize().unwrap().to_string_lossy().into_owned(),
            base_commit: base,
            branch: "ticket-fixture".into(),
            worktree: checkout.clone(),
            write_roots: vec![checkout.clone()],
            claims: BTreeSet::from([format!("worktree:{checkout}")]),
        }
    }

    for mutation in [
        "resource",
        "binding",
        "archived-start",
        "archived-create",
        "shadowed-start",
    ] {
        let root = tempfile::tempdir().unwrap();
        let execution = workspace(root.path());
        let mut state = AppState::new_with_memory_store(
            root.path().to_path_buf(),
            bamboo_memory::memory_store::MemoryStore::new(root.path().join("jiandu")),
        )
        .await
        .unwrap();
        *state.config.write().await = serde_json::from_value(serde_json::json!({
            "provider":"openai", "features":{"ticket_mutation":true,"ticket_dispatch":false},
            "providers":{"openai":{"api_key":"synthetic-unused","model":"synthetic-unused"}}
        }))
        .unwrap();
        state.tickets = Arc::new(
            bamboo_server::app_state::ticket_application::TicketApplication::open(
                root.path(),
                state.storage.clone(),
                state.config.clone(),
            )
            .await,
        );
        let project = state
            .project_store
            .create("Semantic preflight", None)
            .unwrap();
        let binding = WorkspaceBinding {
            path: execution.repo.clone(),
            label: None,
            git_common_dir: None,
        };
        let manifest = state
            .project_store
            .bind_workspace(&project.id, project.revision, binding.clone())
            .unwrap();
        let principal = Principal::User {
            user_id: "host-owner".into(),
        };
        let (service, owner) = state.tickets.authority(principal.clone()).await.unwrap();
        let contract = Contract {
            title: "work".into(),
            objective: "Synthetic Project preflight".into(),
            constraints: vec!["No provider or HTTP-derived authority".into()],
            acceptance: vec!["Fresh Project facts before publication".into()],
            user_acceptance_required: true,
            allowed_tools: BTreeSet::from(["Task".into()]),
        };
        let context = ProjectContextSnapshot {
            project_id: project.id.clone(),
            project_revision: manifest.revision,
            resource_revision: manifest.resource_revision,
            workspace_binding: manifest.workspace_bindings[0].clone(),
            contract_revision: 1,
            contract: contract.clone(),
            sources: BTreeMap::from([("fixture".into(), "v1".into())]),
        };
        let command = service
            .prepare_command(
                &owner,
                "semantic-seed",
                vec![
                    Operation::Create {
                        temp_id: "goal".into(),
                        kind: TicketKind::Goal,
                        parent: None,
                        contract: Contract {
                            title: "goal".into(),
                            ..contract.clone()
                        },
                        depends_on: BTreeSet::new(),
                    },
                    Operation::AssociateProject {
                        ticket_id: "goal".into(),
                        project_id: project.id.clone(),
                    },
                    Operation::Create {
                        temp_id: "work".into(),
                        kind: TicketKind::Work,
                        parent: None,
                        contract: contract.clone(),
                        depends_on: BTreeSet::new(),
                    },
                    Operation::AssociateProject {
                        ticket_id: "work".into(),
                        project_id: project.id.clone(),
                    },
                    Operation::SetProjectContext {
                        work_id: "work".into(),
                        context: context.clone(),
                    },
                    Operation::Ready {
                        work_id: "work".into(),
                    },
                ],
            )
            .unwrap();
        let seeded = state
            .tickets
            .update(principal.clone(), &command)
            .await
            .unwrap();
        let work = seeded.ids["work"].clone();
        let goal = seeded.ids["goal"].clone();
        let text = if mutation == "archived-create" {
            "create child"
        } else {
            "start work"
        };
        service
            .register_user_ingress(
                &owner,
                &VerifiedUserIngress::from_verified_host(
                    "semantic-human".into(),
                    HumanIngressRecord {
                        user_id: "host-owner".into(),
                        source_ingress_seq: 1,
                        text: text.into(),
                        thread_id: None,
                        in_reply_to: None,
                        correlation_id: None,
                    },
                )
                .unwrap(),
            )
            .unwrap();
        let proposal_for = |snapshot: &Snapshot| MessageProposal {
            groups: vec![SemanticGroup {
                group_id: "group".into(),
                item_ids: vec!["item".into()],
                source_quote: text.into(),
                clarification: None,
                operations: if mutation == "shadowed-start" {
                    vec![
                        SemanticOperation::Create {
                            temp_id: work.clone(),
                            kind: TicketKind::Work,
                            parent: None,
                            contract: Contract {
                                title: "detached".into(),
                                ..contract.clone()
                            },
                            depends_on: vec![],
                        },
                        SemanticOperation::Ready {
                            target: TicketReference::Temporary { id: work.clone() },
                        },
                        SemanticOperation::Start {
                            target: TicketReference::Temporary { id: work.clone() },
                            temp_id: "assignment".into(),
                            workspace: Some(execution.clone()),
                        },
                    ]
                } else {
                    vec![if mutation == "archived-create" {
                        SemanticOperation::Create {
                            temp_id: "child".into(),
                            kind: TicketKind::Work,
                            parent: Some(TicketReference::from_ticket(&snapshot.tickets[&goal])),
                            contract: Contract {
                                title: "child".into(),
                                ..contract.clone()
                            },
                            depends_on: vec![],
                        }
                    } else {
                        SemanticOperation::Start {
                            target: TicketReference::from_ticket(&snapshot.tickets[&work]),
                            temp_id: "assignment".into(),
                            workspace: Some(execution.clone()),
                        }
                    }]
                },
            }],
        };
        match mutation {
            "resource" => {
                state
                    .project_store
                    .bump_resource_revision(&project.id, manifest.revision)
                    .unwrap();
            }
            "binding" => {
                state
                    .project_store
                    .unbind_workspace(&project.id, manifest.revision, &binding.path)
                    .unwrap();
            }
            _ => {
                state
                    .project_store
                    .archive(&project.id, manifest.revision)
                    .unwrap();
            }
        }
        let before = service.published().unwrap();
        let result = state
            .tickets
            .resolve_message("semantic-human", &proposal_for(&before.1))
            .await;
        if mutation == "shadowed-start" {
            let response = result.unwrap();
            assert!(
                response["resolution"]["groups"][0]["status"] == "committed",
                "shadowed semantic group must commit"
            );
            let new_work = response["resolution"]["groups"][0]["receipt"]["ids"][work.as_str()]
                .as_str()
                .unwrap();
            assert_ne!(new_work, work);
            let committed = service.published().unwrap();
            assert!(!committed.1.project.links.contains_key(new_work));
            assert_eq!(committed.1.assignments.len(), 1);
            assert_eq!(
                committed.1.assignments.values().next().unwrap().work_id,
                new_work
            );
            assert_eq!(
                canonical_bytes(&committed.1.tickets[&work]).unwrap(),
                canonical_bytes(&before.1.tickets[&work]).unwrap()
            );
            let proposal = proposal_for(&before.1);
            let replay = state
                .tickets
                .resolve_message("semantic-human", &proposal)
                .await
                .unwrap();
            assert_eq!(replay["resolution"], response["resolution"]);
            assert_eq!(
                canonical_bytes(&service.published().unwrap()).unwrap(),
                canonical_bytes(&committed).unwrap()
            );
            let mut changed = proposal;
            changed.groups[0].group_id = "different-group".into();
            assert!(matches!(
                state
                    .tickets
                    .resolve_message("semantic-human", &changed)
                    .await,
                Err(Error::IdempotencyConflict)
            ));
            continue;
        }
        assert!(
            result.is_err(),
            "semantic Project preflight must reject before publication"
        );
        assert!(matches!(
            result,
            Err(Error::RevisionConflict | Error::InvalidTransition(_))
        ));
        assert_eq!(
            canonical_bytes(&service.published().unwrap()).unwrap(),
            canonical_bytes(&before).unwrap()
        );
        assert!(before.1.assignments.is_empty());
        assert!(before.1.intents.is_empty());
        assert!(before.1.resolutions["semantic-human"].proposal.is_none());

        let mut fresh = state.project_store.get(&project.id).unwrap();
        if mutation.starts_with("archived") {
            fresh = state
                .project_store
                .unarchive(&project.id, fresh.revision)
                .unwrap();
        } else if mutation == "binding" {
            fresh = state
                .project_store
                .bind_workspace(&project.id, fresh.revision, binding)
                .unwrap();
        }
        if mutation != "archived-create" {
            let command = service
                .prepare_command(
                    &owner,
                    "adopt-current-context",
                    vec![Operation::SetProjectContext {
                        work_id: work.clone(),
                        context: ProjectContextSnapshot {
                            project_revision: fresh.revision,
                            resource_revision: fresh.resource_revision,
                            workspace_binding: fresh.workspace_bindings[0].clone(),
                            ..context.clone()
                        },
                    }],
                )
                .unwrap();
            state
                .tickets
                .update(principal.clone(), &command)
                .await
                .unwrap();
        }
        let proposal = proposal_for(&service.published().unwrap().1);
        let response = state
            .tickets
            .resolve_message("semantic-human", &proposal)
            .await
            .unwrap();
        assert!(
            response["resolution"]["groups"][0]["status"] == "committed",
            "semantic group must commit after adopting fresh Project context"
        );
        let committed = service.published().unwrap();
        if mutation == "archived-create" {
            let id = response["resolution"]["groups"][0]["receipt"]["ids"]["child"]
                .as_str()
                .unwrap();
            assert_eq!(committed.1.project.links[id], project.id);
            assert!(committed.1.assignments.is_empty());
        } else {
            assert_eq!(committed.1.assignments.len(), 1);
            assert_eq!(committed.1.intents.len(), 1);
            assert!(committed
                .1
                .assignments
                .values()
                .all(|a| a.runtime.is_none()));
        }
        let latest = state.project_store.get(&project.id).unwrap();
        state
            .project_store
            .archive(&project.id, latest.revision)
            .unwrap();
        let replay = state
            .tickets
            .resolve_message("semantic-human", &proposal)
            .await
            .unwrap();
        assert_eq!(replay["resolution"], response["resolution"]);
        assert_eq!(
            canonical_bytes(&service.published().unwrap()).unwrap(),
            canonical_bytes(&committed).unwrap()
        );
        for field in ["quote", "group_id"] {
            let mut changed = proposal.clone();
            if field == "quote" {
                changed.groups[0].source_quote = "changed retry".into();
            } else {
                changed.groups[0].group_id = "different-group".into();
            }
            assert!(matches!(
                state
                    .tickets
                    .resolve_message("semantic-human", &changed)
                    .await,
                Err(Error::IdempotencyConflict)
            ));
        }
    }
}

#[actix_web::test]
async fn review_create_revalidates_inherited_project_and_keeps_exact_replays() {
    use bamboo_tickets::*;
    use std::{
        collections::{BTreeMap, BTreeSet},
        sync::Arc,
    };

    fn create(temp_id: &str, kind: TicketKind, parent: Option<String>) -> Operation {
        Operation::Create {
            temp_id: temp_id.into(),
            kind,
            parent,
            depends_on: BTreeSet::new(),
            contract: Contract {
                title: temp_id.into(),
                objective: "Synthetic membership validation".into(),
                constraints: vec!["No provider execution".into()],
                acceptance: vec!["Fresh Project observation".into()],
                user_acceptance_required: true,
                allowed_tools: BTreeSet::from(["Task".into()]),
            },
        }
    }

    let root = tempfile::tempdir().unwrap();
    let mut state = AppState::new_with_memory_store(
        root.path().to_path_buf(),
        bamboo_memory::memory_store::MemoryStore::new(root.path().join("jiandu")),
    )
    .await
    .unwrap();
    *state.config.write().await = serde_json::from_value(serde_json::json!({
        "provider":"openai","features":{"ticket_mutation":true,"ticket_dispatch":false},
        "providers":{"openai":{"api_key":"fixture-unused","model":"fixture-unused"}}
    }))
    .unwrap();
    state.tickets = Arc::new(
        bamboo_server::app_state::ticket_application::TicketApplication::open(
            root.path(),
            state.storage.clone(),
            state.config.clone(),
        )
        .await,
    );
    let project = state
        .project_store
        .create("Inherited membership", None)
        .unwrap();
    // The caller is an already verified typed Host owner, not HTTP-derived authority.
    let principal = Principal::User {
        user_id: "host-owner".into(),
    };
    let (service, owner) = state.tickets.authority(principal.clone()).await.unwrap();
    let seed = service
        .prepare_command(
            &owner,
            "existing-parent",
            vec![
                create("parent", TicketKind::Goal, None),
                Operation::AssociateProject {
                    ticket_id: "parent".into(),
                    project_id: project.id.clone(),
                },
            ],
        )
        .unwrap();
    let seeded = state
        .tickets
        .update(principal.clone(), &seed)
        .await
        .unwrap();
    let parent = seeded.ids["parent"].clone();
    let chain = service
        .prepare_command(
            &owner,
            "active-temp-chain",
            vec![
                create("root", TicketKind::Goal, None),
                Operation::AssociateProject {
                    ticket_id: "root".into(),
                    project_id: project.id.clone(),
                },
                create("nested", TicketKind::Goal, Some("root".into())),
                create("work", TicketKind::Work, Some("nested".into())),
                create("spare", TicketKind::Work, Some("root".into())),
            ],
        )
        .unwrap();
    let receipt = state
        .tickets
        .update(principal.clone(), &chain)
        .await
        .unwrap();
    let snapshot = service.published().unwrap().1;
    for temp in ["root", "nested", "work", "spare"] {
        assert_eq!(snapshot.project.links[&receipt.ids[temp]], project.id);
    }
    let definition = |name: &str| SprintDefinition {
        name: name.into(),
        goal: "Synthetic archive contract".into(),
        starts_at: None,
        ends_at: None,
    };
    let sprint_command = |operation_id: &str, id: &str, action| {
        let snapshot = service.published().unwrap().1;
        SprintCommand {
            operation_id: operation_id.into(),
            binding: snapshot.binding,
            expected_seq: snapshot.seq,
            expected_epoch: snapshot.authority_epoch,
            project_id: project.id.clone(),
            sprint_id: SprintId::parse(id).unwrap(),
            source: "typed Host owner archive contract".into(),
            action,
        }
    };
    let sprint_create = sprint_command(
        "create-first-sprint",
        "one",
        SprintAction::Create {
            definition: definition("one"),
        },
    );
    let sprint_receipt = state
        .tickets
        .sprint_command(principal.clone(), &sprint_create)
        .await
        .unwrap();
    for (operation_id, id, action) in [
        (
            "create-second-sprint",
            "two",
            SprintAction::Create {
                definition: definition("two"),
            },
        ),
        (
            "add-before-archive",
            "one",
            SprintAction::Add {
                expected_revision: 1,
                work_id: receipt.ids["work"].clone(),
            },
        ),
        (
            "start-before-archive",
            "one",
            SprintAction::Start {
                expected_revision: 2,
            },
        ),
    ] {
        state
            .tickets
            .sprint_command(principal.clone(), &sprint_command(operation_id, id, action))
            .await
            .unwrap();
    }
    state
        .project_store
        .archive(&project.id, project.revision)
        .unwrap();
    let before = service.published().unwrap();
    assert_eq!(
        state
            .tickets
            .update(principal.clone(), &chain)
            .await
            .unwrap(),
        receipt
    );
    assert_eq!(service.published().unwrap().0, before.0);
    assert_eq!(
        state
            .tickets
            .sprint_command(principal.clone(), &sprint_create)
            .await
            .unwrap(),
        sprint_receipt
    );
    let mut changed = chain.clone();
    changed
        .operations
        .push(create("changed-retry", TicketKind::Work, None));
    assert!(matches!(
        state.tickets.update(principal.clone(), &changed).await,
        Err(Error::IdempotencyConflict)
    ));
    let mut changed_sprint = sprint_create.clone();
    changed_sprint.source = "different retry input".into();
    assert!(matches!(
        state
            .tickets
            .sprint_command(principal.clone(), &changed_sprint)
            .await,
        Err(Error::IdempotencyConflict)
    ));
    assert_eq!(service.published().unwrap().0, before.0);

    for (operation_id, operations) in [
        (
            "archived-explicit-project",
            vec![
                create("child", TicketKind::Work, None),
                Operation::AssociateProject {
                    ticket_id: "child".into(),
                    project_id: project.id.clone(),
                },
            ],
        ),
        (
            "archived-existing-parent",
            vec![create("child", TicketKind::Work, Some(parent.clone()))],
        ),
        (
            "archived-nested-parent",
            vec![
                create(
                    "new-goal",
                    TicketKind::Goal,
                    Some(receipt.ids["nested"].clone()),
                ),
                create("child", TicketKind::Work, Some("new-goal".into())),
            ],
        ),
    ] {
        let command = service
            .prepare_command(&owner, operation_id, operations)
            .unwrap();
        let result = state.tickets.update(principal.clone(), &command).await;
        assert!(
            matches!(&result, Err(Error::InvalidTransition(reason)) if reason.contains("archived")),
            "Create must revalidate inherited Project membership before publication: {result:?}"
        );
        let after = service.published().unwrap();
        assert_eq!(after.0, before.0);
        assert_eq!(
            canonical_bytes(&after.1).unwrap(),
            canonical_bytes(&before.1).unwrap()
        );
    }
    for (index, (id, action)) in [
        (
            "new",
            SprintAction::Create {
                definition: definition("new"),
            },
        ),
        (
            "one",
            SprintAction::Edit {
                expected_revision: 3,
                definition: definition("edited"),
            },
        ),
        (
            "two",
            SprintAction::Start {
                expected_revision: 1,
            },
        ),
        (
            "one",
            SprintAction::Add {
                expected_revision: 3,
                work_id: receipt.ids["spare"].clone(),
            },
        ),
        (
            "one",
            SprintAction::Remove {
                expected_revision: 3,
                work_id: receipt.ids["work"].clone(),
            },
        ),
        (
            "one",
            SprintAction::Close {
                expected_revision: 3,
                dispositions: BTreeMap::from([(
                    receipt.ids["work"].clone(),
                    SprintDestination::Backlog,
                )]),
                target_revisions: BTreeMap::new(),
            },
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let command = sprint_command(&format!("archived-sprint-{index}"), id, action);
        let result = state
            .tickets
            .sprint_command(principal.clone(), &command)
            .await;
        assert!(
            matches!(&result, Err(Error::InvalidTransition(reason)) if reason.contains("archived")),
            "new Sprint mutations must revalidate the active Project: {result:?}"
        );
        let after = service.published().unwrap();
        assert_eq!(after.0, before.0);
        assert_eq!(
            canonical_bytes(&after.1).unwrap(),
            canonical_bytes(&before.1).unwrap()
        );
    }

    // A temporary ID shadows the old canonical spelling, exactly as core allocation does.
    // This new unlinked Goal and its child do not inherit the archived original Goal's link.
    let unlinked = service
        .prepare_command(
            &owner,
            "unlinked-shadowed-parent",
            vec![
                create(&parent, TicketKind::Goal, None),
                create("child", TicketKind::Work, Some(parent.clone())),
            ],
        )
        .unwrap();
    let unlinked = state.tickets.update(principal, &unlinked).await.unwrap();
    let after = service.published().unwrap().1;
    assert!(!after.project.links.contains_key(&unlinked.ids[&parent]));
    assert!(!after.project.links.contains_key(&unlinked.ids["child"]));
    assert_eq!(after.project.links[&parent], project.id);
    assert!(after.assignments.is_empty());
    assert!(after.intents.is_empty());
}

#[actix_web::test]
async fn project_board_owner_route_uses_explicit_membership_and_rejects_unknown_project() {
    use actix_web::{test, App};
    use std::sync::Arc;
    let root = tempfile::tempdir().unwrap();
    let mut state = AppState::new_with_memory_store(
        root.path().to_path_buf(),
        bamboo_memory::memory_store::MemoryStore::new(root.path().join("jiandu")),
    )
    .await
    .unwrap();
    *state.config.write().await = serde_json::from_value(serde_json::json!({
        "provider":"openai","features":{"ticket_mutation":true},
        "providers":{"openai":{"api_key":"fixture","model":"fixture-model"}}
    }))
    .unwrap();
    state.tickets = Arc::new(
        bamboo_server::app_state::ticket_application::TicketApplication::open(
            root.path(),
            state.storage.clone(),
            state.config.clone(),
        )
        .await,
    );
    let project = state.project_store.create("Board", None).unwrap();
    let service = state.tickets.service().unwrap();
    let state = web::Data::new(state);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let request = serde_json::json!({"project_id":project.id,"limit":10});
    let denied = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/tickets/project-board")
            .peer_addr("203.0.113.1:5700".parse().unwrap())
            .set_json(&request)
            .to_request(),
    )
    .await;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    let snapshot = service.published().unwrap().1;
    let command = serde_json::json!({"operation_id":"link-project", "binding":snapshot.binding,
        "expected_seq":snapshot.seq,"expected_epoch":snapshot.authority_epoch,
        "operations":[{"op":"create","temp_id":"w","kind":"work","parent":null,
        "depends_on":[],"contract":{"title":"Delivery","objective":"Build","constraints":[],
        "acceptance":["Test"],"user_acceptance_required":true,"allowed_tools":["Task"]}},
        {"op":"associate_project","ticket_id":"w","project_id":project.id}]});
    let updated = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/tickets/update")
            .peer_addr("127.0.0.1:5700".parse().unwrap())
            .set_json(&command)
            .to_request(),
    )
    .await;
    assert_eq!(updated.status(), StatusCode::OK);
    let response = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/tickets/project-board")
            .peer_addr("127.0.0.1:5700".parse().unwrap())
            .set_json(&request)
            .to_request(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body: serde_json::Value = test::read_body_json(response).await;
    assert_eq!(body["coverage"], "authoritative_scope");
    assert_eq!(body["data"]["counts"]["todo"], 1);
    assert_eq!(body["data"]["rows"][0]["stage"], "todo");
    assert!(body["data"]["rows"][0]["context"].is_null());
    let snapshot = service.published().unwrap().1;
    let mut invalid = command;
    invalid["operation_id"] = "missing-project".into();
    invalid["expected_seq"] = snapshot.seq.into();
    invalid["operations"][1]["project_id"] = "missing-project".into();
    let before = service.published().unwrap().0;
    let response = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/tickets/update")
            .peer_addr("127.0.0.1:5700".parse().unwrap())
            .set_json(&invalid)
            .to_request(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(service.published().unwrap().0, before);
    // Host validation uses registered Project facts, not client-provided paths
    // or revisions. Context metadata cannot create a grant or Assignment.
    let workspace = tempfile::tempdir().unwrap();
    let manifest = state
        .project_store
        .bind_workspace(
            &project.id,
            project.revision,
            bamboo_domain::WorkspaceBinding {
                path: workspace.path().to_string_lossy().into(),
                label: None,
                git_common_dir: None,
            },
        )
        .unwrap();
    let snapshot = service.published().unwrap().1;
    let work = snapshot.tickets.values().next().unwrap();
    let context = serde_json::json!({"project_id":project.id,"project_revision":manifest.revision,
        "resource_revision":manifest.resource_revision,"workspace_binding":manifest.workspace_bindings[0],
        "contract_revision":work.contract_revision,"contract":work.contract,"sources":{"spec":"v1"}});
    for (operation_id, supplied, status) in [
        (
            "stale-resource",
            {
                let mut c = context.clone();
                c["resource_revision"] = 0.into();
                c
            },
            StatusCode::CONFLICT,
        ),
        (
            "unregistered-binding",
            {
                let mut c = context.clone();
                c["workspace_binding"]["path"] = "/unregistered".into();
                c
            },
            StatusCode::CONFLICT,
        ),
        ("adopt-context", context, StatusCode::OK),
    ] {
        let request = serde_json::json!({"operation_id":operation_id,"binding":snapshot.binding,
            "expected_seq":snapshot.seq,"expected_epoch":snapshot.authority_epoch,
            "operations":[{"op":"set_project_context","work_id":work.id,"context":supplied}]});
        let response = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/tickets/update")
                .peer_addr("127.0.0.1:5700".parse().unwrap())
                .set_json(&request)
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), status, "{operation_id}");
        if status != StatusCode::OK {
            assert_eq!(service.published().unwrap().0, before);
        }
    }
    let snapshot = service.published().unwrap().1;
    assert_eq!(snapshot.project.work_contexts.len(), 1);
    assert!(snapshot.assignments.is_empty());
}

/// Real loopback routes with synthetic domain records and no provider execution.
/// An explicit receipt path keeps the same test binary alive for Lotus QA.
#[actix_web::test]
async fn pending_context_live_routes_preserve_adoption_and_revalidate_original_dispatch() {
    use actix_web::{App, HttpServer};
    use bamboo_domain::WorkspaceBinding;
    use bamboo_tickets::*;
    use std::{collections::BTreeSet, sync::Arc};

    let root = tempfile::tempdir().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let mut state = AppState::new_with_memory_store(
        root.path().to_path_buf(),
        bamboo_memory::memory_store::MemoryStore::new(root.path().join("jiandu")),
    )
    .await
    .unwrap();
    *state.config.write().await = serde_json::from_value(serde_json::json!({
        "provider":"openai", "features":{"ticket_mutation":true,"ticket_dispatch":true},
        "providers":{"openai":{"api_key":"synthetic-unused","model":"synthetic-unused"}}
    }))
    .unwrap();
    state.tickets = Arc::new(
        bamboo_server::app_state::ticket_application::TicketApplication::open(
            root.path(),
            state.storage.clone(),
            state.config.clone(),
        )
        .await,
    );
    let project = state
        .project_store
        .create("Context boundary fixture", None)
        .unwrap();
    let manifest = state
        .project_store
        .bind_workspace(
            &project.id,
            project.revision,
            WorkspaceBinding {
                path: workspace
                    .path()
                    .canonicalize()
                    .unwrap()
                    .to_string_lossy()
                    .into(),
                label: None,
                git_common_dir: None,
            },
        )
        .unwrap();
    let principal = Principal::User {
        user_id: "host-owner".into(),
    };
    let (service, owner) = state.tickets.authority(principal.clone()).await.unwrap();
    let contract = Contract {
        title: "Live metadata boundary".into(),
        objective: "Synthetic context proof".into(),
        constraints: vec!["No provider or real user data".into()],
        acceptance: vec!["Exact adopted revision".into()],
        user_acceptance_required: true,
        allowed_tools: BTreeSet::from(["Task".into()]),
    };
    let adopted = ProjectContextSnapshot {
        project_id: project.id.clone(),
        project_revision: manifest.revision,
        resource_revision: manifest.resource_revision,
        workspace_binding: manifest.workspace_bindings[0].clone(),
        contract_revision: 1,
        contract: contract.clone(),
        sources: std::collections::BTreeMap::from([("fixture-spec".into(), "v1".into())]),
    };
    let command = service
        .prepare_command(
            &owner,
            "live-create",
            vec![
                Operation::Create {
                    temp_id: "w".into(),
                    kind: TicketKind::Work,
                    parent: None,
                    contract: contract.clone(),
                    depends_on: BTreeSet::new(),
                },
                Operation::AssociateProject {
                    ticket_id: "w".into(),
                    project_id: project.id.clone(),
                },
                Operation::SetProjectContext {
                    work_id: "w".into(),
                    context: adopted.clone(),
                },
                Operation::Ready {
                    work_id: "w".into(),
                },
                Operation::Create {
                    temp_id: "cancelled".into(),
                    kind: TicketKind::Work,
                    parent: None,
                    contract: Contract {
                        title: "Cancelled fixture".into(),
                        ..contract
                    },
                    depends_on: BTreeSet::new(),
                },
                Operation::AssociateProject {
                    ticket_id: "cancelled".into(),
                    project_id: project.id.clone(),
                },
            ],
        )
        .unwrap();
    let created = service.execute(&owner, &command).unwrap();
    let cancel = service
        .prepare_command(
            &owner,
            "live-cancel",
            vec![Operation::Cancel {
                work_id: created.ids["cancelled"].clone(),
            }],
        )
        .unwrap();
    service.execute(&owner, &cancel).unwrap();
    let work = created.ids["w"].clone();
    let path = workspace
        .path()
        .canonicalize()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let start = service
        .prepare_command(
            &owner,
            "live-start",
            vec![Operation::Start {
                work_id: work.clone(),
                temp_id: "assignment".into(),
                workspace: Some(ExecutionWorkspace {
                    repo: path.clone(),
                    base_commit: "a".repeat(40),
                    branch: "synthetic-fixture".into(),
                    worktree: path.clone(),
                    write_roots: vec![path.clone()],
                    claims: BTreeSet::from([format!("worktree:{path}")]),
                }),
            }],
        )
        .unwrap();
    let started = service.execute(&owner, &start).unwrap();
    let assignment = started.ids["assignment"].clone();
    let original = service.published().unwrap().1;
    let a = &original.assignments[&assignment];
    let dispatch_key = a.dispatch_key.clone();
    let spec_hash = original.intents[&dispatch_key].spec_hash.clone();
    let updated = state
        .project_store
        .bind_workspace(
            &project.id,
            manifest.revision,
            WorkspaceBinding {
                path: other
                    .path()
                    .canonicalize()
                    .unwrap()
                    .to_string_lossy()
                    .into(),
                label: None,
                git_common_dir: None,
            },
        )
        .unwrap();
    // Adding another binding changes Project metadata, not the resource
    // counter. Advance the actual resource ledger for the stale-intent guard.
    let updated = state
        .project_store
        .bump_resource_revision(&project.id, updated.revision)
        .unwrap();
    assert!(updated.resource_revision > adopted.resource_revision);
    let mut pending = adopted.clone();
    pending.project_revision = updated.revision;
    pending.resource_revision = updated.resource_revision;
    let queue = service
        .prepare_command(
            &owner,
            "live-queue",
            vec![Operation::SetProjectContext {
                work_id: work.clone(),
                context: pending.clone(),
            }],
        )
        .unwrap();
    state
        .tickets
        .update(principal.clone(), &queue)
        .await
        .unwrap();
    // The newer candidate must not authorize the old immutable pending intent.
    // Replaying reaches ensure() before any adapter/provider admission.
    let replay = state.tickets.dispatch(principal, &start).await.unwrap();
    assert_eq!(replay["runtime"], serde_json::json!([]));
    assert_eq!(replay["errors"][0]["status_code"], 409, "{replay}");
    assert!(service.published().unwrap().1.assignments[&assignment]
        .runtime
        .is_none());
    assert_eq!(
        service.published().unwrap().1.project.assignment_contexts,
        original.project.assignment_contexts
    );
    // Install only synthetic runtime facts for UI observation, never a real run.
    let runtime = Authority::from_verified_host(original.binding, Principal::Runtime);
    let command = service
        .prepare_command(
            &runtime,
            "live-synthetic-running",
            vec![
                Operation::Admitted {
                    assignment_id: assignment.clone(),
                    receipt: RuntimeReceipt {
                        dispatch_key,
                        spec_hash,
                        run_id: "synthetic-no-provider-run".into(),
                        session_id: "synthetic-worker".into(),
                    },
                },
                Operation::Running {
                    assignment_id: assignment.clone(),
                },
            ],
        )
        .unwrap();
    service.execute(&runtime, &command).unwrap();
    state.config.write().await.features.ticket_dispatch = false;
    let state = web::Data::new(state);
    let address =
        std::env::var("BAMBOO_PROJECT_BOARD_FIXTURE_ADDR").unwrap_or_else(|_| "127.0.0.1:0".into());
    let address: std::net::SocketAddr = address.parse().unwrap();
    assert!(address.ip().is_loopback());
    let listener = std::net::TcpListener::bind(address).unwrap();
    let address = listener.local_addr().unwrap();
    let server_state = state.clone();
    let frontend = std::env::var_os("BAMBOO_PROJECT_BOARD_FRONTEND").map(std::path::PathBuf::from);
    let server = HttpServer::new(move || {
        let frontend = frontend.clone();
        App::new()
            .app_data(server_state.clone())
            .configure(bamboo_server::configure_routes)
            .configure(move |cfg| {
                if let Some(path) = frontend {
                    cfg.service(actix_files::Files::new("/", path).index_file("index.html"));
                }
            })
    })
    .workers(1)
    .listen(listener)
    .unwrap()
    .run();
    let handle = server.handle();
    let task = actix_web::rt::spawn(server);
    let base = format!("http://{address}");
    let client = reqwest::Client::new();
    assert!(client
        .get(format!("{base}/healthz"))
        .send()
        .await
        .unwrap()
        .status()
        .is_success());
    assert!(client
        .get(format!("{base}/api/v1/projects"))
        .send()
        .await
        .unwrap()
        .status()
        .is_success());
    let board = client
        .post(format!("{base}/api/v1/tickets/project-board"))
        .json(&serde_json::json!({"project_id":project.id,"include_cancelled":true,"limit":100}))
        .send()
        .await
        .unwrap();
    assert!(board.status().is_success());
    let board: serde_json::Value = board.json().await.unwrap();
    assert_eq!(board["data"]["counts"]["doing"], 1);
    assert_eq!(board["data"]["counts"]["cancelled"], 1);
    let row = board["data"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["ticket"]["id"] == work)
        .unwrap();
    assert_eq!(
        row["adopted_context"],
        serde_json::to_value(&adopted).unwrap()
    );
    assert_eq!(
        row["pending_context"],
        serde_json::to_value(&pending).unwrap()
    );
    let inspect=client.post(format!("{base}/api/v1/tickets/inspect")).json(&serde_json::json!({"ids":[work],"depth":0,"budget_bytes":32768,"fixed_commit":board["snapshot"]["commit"]})).send().await.unwrap();
    assert!(inspect.status().is_success());
    assert!(inspect.text().await.unwrap().contains(&assignment));
    if let Some(receipt) = std::env::var_os("BAMBOO_PROJECT_BOARD_FIXTURE_RECEIPT") {
        let receipt = std::path::PathBuf::from(receipt);
        let stop = receipt.with_extension("stop");
        let pause = receipt.with_extension("pause-stop");
        let proof = serde_json::json!({"base_url":base,"root":root.path(),"project_id":project.id,"work_id":work,"assignment_id":assignment,
            "auth":"loopback local_bypass; no credentials","runtime":"synthetic records only; no provider execution","ticket_dispatch":false,
            "adopted":adopted,"pending":pending,"pause_stop_marker":pause,"shutdown_marker":stop,
            "source":std::env::var("BAMBOO_FIXTURE_SOURCE").ok(),"binary":std::env::current_exe().unwrap()});
        std::fs::write(&receipt, serde_json::to_vec_pretty(&proof).unwrap()).unwrap();
        let mut paused = false;
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(900);
        while !stop.exists() && tokio::time::Instant::now() < deadline {
            if !paused && pause.exists() {
                // Preserve an actual browser command. The marker supplies only
                // the delayed runtime confirmation in that case.
                let current = service.published().unwrap().1;
                let ticket = &current.tickets[&work];
                if !ticket.paused && ticket.state != WorkState::Cancelled {
                    let command = service
                        .prepare_command(
                            &owner,
                            "live-pause",
                            vec![Operation::Pause {
                                work_id: work.clone(),
                                reason: "fixture safe boundary".into(),
                            }],
                        )
                        .unwrap();
                    service.execute(&owner, &command).unwrap();
                }
                let command = service
                    .prepare_command(
                        &runtime,
                        "live-confirm-stop",
                        vec![Operation::ConfirmStopped {
                            assignment_id: assignment.clone(),
                            effects_reconciled: true,
                        }],
                    )
                    .unwrap();
                service.execute(&runtime, &command).unwrap();
                paused = true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }
    handle.stop(true).await;
    task.await.unwrap().unwrap();
}
