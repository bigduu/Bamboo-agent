use super::*;
use bamboo_agent_core::tools::ExecutingSupervisorObservation;
use bamboo_config::Config;
use bamboo_domain::{Session, SessionAuthorityIdentity, Storage, DEFAULT_SUPERVISOR_SESSION_ID};
use bamboo_storage::SessionStoreV2;
use tokio::sync::RwLock;
#[path = "tests/variants.rs"]
mod variants;

struct Fixture {
    _root: tempfile::TempDir,
    app: Arc<TicketApplication>,
    storage: Arc<SessionStoreV2>,
    session: Session,
}
impl Fixture {
    async fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let storage = Arc::new(SessionStoreV2::new(root.path().join("host")).await.unwrap());
        let config: Config = serde_json::from_value(
            json!({"provider":"openai","features":{"ticket_mutation":true,"ticket_dispatch":true},
            "providers":{"openai":{"api_key":"fixture","model":"fixture-model"}}}),
        )
        .unwrap();
        let app = Arc::new(
            TicketApplication::open(root.path(), storage.clone(), Arc::new(RwLock::new(config)))
                .await,
        );
        let session = storage
            .load_root_authority(DEFAULT_SUPERVISOR_SESSION_ID)
            .await
            .unwrap()
            .unwrap();
        Self {
            _root: root,
            app,
            storage,
            session,
        }
    }
    fn ctx(&self) -> ToolCtx {
        let mut ctx = ToolCtx::none("model-call");
        ctx.session_id = Some(Arc::from(self.session.id.as_str()));
        ctx.executing_supervisor =
            ExecutingSupervisorObservation::capture_from_executing_session(&self.session);
        ctx
    }
    fn mutation(&self, id: &str, operations: Value) -> Value {
        let snapshot = self.app.service().unwrap().published().unwrap().1;
        json!({"operation_id":id,"expected_seq":snapshot.seq,"expected_epoch":snapshot.authority_epoch,"operations":operations})
    }
    fn tool(&self, name: &'static str) -> TicketTool {
        TicketTool {
            app: Arc::downgrade(&self.app),
            name,
        }
    }
}

async fn invoke(tool: &TicketTool, args: Value, ctx: ToolCtx) -> (bool, Value) {
    let result = tool.invoke(args, ctx).await.unwrap().into_tool_result();
    (
        result.success,
        serde_json::from_str(&result.result).unwrap(),
    )
}

#[tokio::test]
async fn work_review_refuses_missing_caller_and_plan_mode_before_accounting() {
    let fixture = Fixture::new().await;
    let tool = fixture.tool("work_review");
    let args = json!({
        "project_id":"project", "work_id":"work", "assignment_id":"assignment",
        "operation_id":"126c8257-7631-4540-997d-6fe532c774d0"
    });
    let service = fixture.app.service().unwrap();
    let before = service.published().unwrap().0;
    assert!(matches!(
        tool.call(args.clone(), &fixture.ctx()).await,
        Err(Error::ScopeDenied(reason)) if reason.contains("original Work Review caller missing")
    ));
    let mut ctx = fixture.ctx();
    ctx.executing_caller = Some(Arc::new(bamboo_domain::SessionCallerReference::from(
        &fixture.session,
    )));
    ctx.plan_read_only = true;
    assert!(matches!(
        tool.call(args, &ctx).await,
        Err(Error::ScopeDenied(reason)) if reason.contains("Plan mode is read-only")
    ));
    assert_eq!(service.published().unwrap().0, before);
}

#[tokio::test]
async fn cached_ticket_tools_do_not_own_or_recreate_a_dropped_application() {
    let fixture = Fixture::new().await;
    let tools: Vec<_> = NAMES.iter().map(|&name| fixture.tool(name)).collect();
    let (ok, live) = invoke(&tools[0], json!({}), fixture.ctx()).await;
    assert!(ok, "live canonical Supervisor authorizes the read: {live}");
    let old_application = Arc::downgrade(&fixture.app);
    let (before, old_writer) = {
        let service = fixture.app.service().unwrap();
        (service.published().unwrap().1, Arc::downgrade(&service))
    };
    let Fixture {
        _root: root,
        app,
        session,
        ..
    } = fixture;
    let writer_root = root
        .path()
        .join("tickets")
        .join(before.binding.scope_id.strip_prefix("supervisor/").unwrap());
    let head = std::fs::read(writer_root.join("HEAD")).unwrap();
    drop(app);
    assert!(old_application.upgrade().is_none());
    for tool in &tools {
        let mut ctx = ToolCtx::none("retained-tool");
        ctx.session_id = Some(Arc::from(session.id.as_str()));
        ctx.executing_supervisor =
            ExecutingSupervisorObservation::capture_from_executing_session(&session);
        let (ok, unavailable) = invoke(tool, json!({}), ctx).await;
        assert!(!ok, "cached {} must not recreate the Host", tool.name);
        assert_eq!(unavailable["status_code"], 503, "{unavailable}");
    }
    assert_eq!(std::fs::read(writer_root.join("HEAD")).unwrap(), head);
    let reopened = TicketService::open(&writer_root, before.binding.clone()).unwrap();
    assert!(old_writer.upgrade().is_none());
    let after = reopened.published().unwrap().1;
    assert_eq!(
        after.authority_epoch,
        before.authority_epoch.checked_add(1).unwrap()
    );
    assert_eq!(
        canonical_bytes(&after.assignments).unwrap(),
        canonical_bytes(&before.assignments).unwrap()
    );
    assert_eq!(
        canonical_bytes(&after.intents).unwrap(),
        canonical_bytes(&before.intents).unwrap()
    );
}

#[tokio::test]
async fn ticket_tools_require_original_incarnation_and_ignore_no_json_authority() {
    let f = Fixture::new().await;
    let tool = f.tool("work_overview");
    let (ok, denied) = invoke(&tool, json!({}), ToolCtx::none("none")).await;
    assert!(!ok);
    assert_eq!(denied["status_code"], 403);
    let mut old = f.session.clone();
    old.authority_identity = SessionAuthorityIdentity::Supervisor {
        incarnation_id: uuid::Uuid::new_v4(),
    };
    let mut ctx = f.ctx();
    ctx.executing_supervisor = ExecutingSupervisorObservation::capture_from_executing_session(&old);
    let (ok, denied) = invoke(&tool, json!({}), ctx).await;
    assert!(!ok);
    assert_eq!(denied["status_code"], 403);
    let mut child = f.ctx();
    child.session_id = Some(Arc::from("sibling-child"));
    assert_eq!(invoke(&tool, json!({}), child).await.1["status_code"], 403);
    let (ok, overview) = invoke(&tool, json!({}), f.ctx()).await;
    assert!(ok);
    assert_eq!(overview["data"]["work_count"], 0);
}

#[tokio::test]
async fn ticket_model_update_replays_exact_receipt_and_cannot_write_ingress_or_user_approval() {
    let f = Fixture::new().await;
    let tool = f.tool("work_update");
    let args = f.mutation("create", json!([
        {"op":"create","temp_id":"work","kind":"work","parent":null,"depends_on":[],"contract":{
            "title":"One Work","objective":"One result","constraints":["Own plan only"],"acceptance":["Exact output"],"user_acceptance_required":true,"allowed_tools":["Task"]}},
        {"op":"ready","work_id":"work"}]));
    let first = invoke(&tool, args.clone(), f.ctx()).await;
    assert!(first.0);
    assert_eq!(invoke(&tool, args.clone(), f.ctx()).await, first);
    let mut changed = args.clone();
    changed["operations"][0]["contract"]["title"] = json!("Changed");
    assert_eq!(invoke(&tool, changed, f.ctx()).await.1["status_code"], 409);
    let forbidden = f.mutation("approve", json!([{"op":"decide_approval","request_id":"other-work","prompt_revision":1,"fingerprint":"forged","approve":true}]));
    assert_eq!(
        invoke(&tool, forbidden, f.ctx()).await.1["status_code"],
        403
    );
    let mut forged = args;
    forged["principal"] = json!({"runtime":true});
    assert_eq!(invoke(&tool, forged, f.ctx()).await.1["status_code"], 422);
    let mut readonly = f.ctx();
    readonly.plan_read_only = true;
    assert_eq!(
        invoke(&tool, f.mutation("other", json!([])), readonly)
            .await
            .1["status_code"],
        403
    );
    assert!(f.session.task_list.is_none());
}

async fn submitted_work(f: &Fixture, evidence: String) -> (String, String, String) {
    let (service, supervisor) = f
        .app
        .authority(Principal::Supervisor {
            session_id: f.session.id.clone(),
        })
        .await
        .unwrap();
    let operations = serde_json::from_value(json!([
        {"op":"create","temp_id":"work","kind":"work","parent":null,"depends_on":[],"contract":{
            "title":"One Work","objective":"One result","constraints":[],"acceptance":["Exact output"],
            "user_acceptance_required":true,"allowed_tools":["Task"]}},
        {"op":"ready","work_id":"work"},
        {"op":"start","work_id":"work","temp_id":"assignment","workspace":null}
    ])).unwrap();
    let create = service
        .prepare_command(&supervisor, "handoff-create", operations)
        .unwrap();
    let ids = service.execute(&supervisor, &create).unwrap().ids;
    let snapshot = service.published().unwrap().1;
    let binding = snapshot.binding.clone();
    let assignment = &snapshot.assignments[&ids["assignment"]];
    let runtime = Authority::from_verified_host(binding.clone(), Principal::Runtime);
    let receipt = RuntimeReceipt {
        dispatch_key: assignment.dispatch_key.clone(),
        spec_hash: snapshot.intents[&assignment.dispatch_key].spec_hash.clone(),
        run_id: "retained-run".into(),
        session_id: "missing-execution-session".into(),
    };
    let admit = service
        .prepare_command(
            &runtime,
            "handoff-admit",
            vec![
                Operation::Admitted {
                    assignment_id: assignment.id.clone(),
                    receipt: receipt.clone(),
                },
                Operation::Running {
                    assignment_id: assignment.id.clone(),
                },
            ],
        )
        .unwrap();
    service.execute(&runtime, &admit).unwrap();
    let worker = Authority::from_verified_host(
        binding,
        Principal::Worker {
            assignment_id: assignment.id.clone(),
            generation: assignment.generation,
            run_id: receipt.run_id,
            session_id: receipt.session_id,
        },
    );
    let artifact = service
        .store_artifact(&runtime, b"original artifact bytes")
        .unwrap();
    let submit = service
        .prepare_command(
            &worker,
            "handoff-submit",
            vec![Operation::Submit {
                assignment_id: assignment.id.clone(),
                temp_id: "submission".into(),
                evidence: vec![evidence],
                artifacts: vec![artifact.clone()],
            }],
        )
        .unwrap();
    let submission = &service.execute(&worker, &submit).unwrap().ids["submission"];

    (ids["work"].clone(), submission.clone(), artifact.sha256)
}

#[tokio::test]
async fn exact_handoff_tool_reads_a_submission_under_original_supervisor_authority() {
    let f = Fixture::new().await;
    let (work, submission, sha256) = submitted_work(&f, "retained evidence".into()).await;
    let args = json!({
        "ids":[work],"depth":0,"sections":[],"budget_bytes":4096,
        "submission_id":submission, "source_path":"src/example.rs",
    });
    let tool = f.tool("work_inspect");
    let mut plan = f.ctx();
    plan.plan_read_only = true;
    let (ok, view) = invoke(&tool, args.clone(), plan).await;
    assert!(ok, "{view}");
    assert_eq!(view["submission_id"], submission);
    assert_eq!(view["artifacts"][0]["sha256"], sha256);
    assert_eq!(view["committed_plan"]["steps"], json!([]));
    assert_eq!(
        view["source_reads"]["status"],
        "execution_evidence_unavailable"
    );
    assert_eq!(
        invoke(&tool, args, ToolCtx::none("unobserved")).await.1["status_code"],
        403
    );
}

#[tokio::test]
async fn work_inspect_reports_exact_retry_budget_for_visible_submission_history() {
    let f = Fixture::new().await;
    let (work, _, _) = submitted_work(&f, "原始记录".repeat(1100)).await;
    let tool = f.tool("work_inspect");
    let mut args = json!({
        "ids":[work], "depth":0, "sections":["submissions"], "budget_bytes":4000,
        "fixed_commit":null
    });
    let (ok, denied) = invoke(&tool, args.clone(), ToolCtx::none("unobserved")).await;
    assert!(!ok);
    assert_eq!(denied["status_code"], 403);
    assert!(denied.get("minimum_budget_bytes").is_none());

    let (ok, error) = invoke(&tool, args.clone(), f.ctx()).await;
    assert!(!ok);
    assert_eq!(error["status_code"], 422);
    assert_eq!(error["error"], "context_budget_exceeded");
    assert_eq!(error["largest_section"], "submissions", "{error}");
    assert!(!error.to_string().contains("原始记录"));
    let minimum = error["minimum_budget_bytes"].as_u64().unwrap();
    assert!(minimum > 12000);
    assert_eq!(error["max_budget_bytes"], 65536);
    for budget in [12000, minimum - 1] {
        args["budget_bytes"] = json!(budget);
        let (ok, refused) = invoke(&tool, args.clone(), f.ctx()).await;
        assert!(!ok);
        assert_eq!(refused["minimum_budget_bytes"], minimum);
    }
    args["budget_bytes"] = json!(minimum);
    let (ok, page) = invoke(&tool, args.clone(), f.ctx()).await;
    assert!(ok, "{page}");
    assert_eq!(
        canonical_bytes(&page["data"]).unwrap().len() as u64,
        minimum
    );
    assert_eq!(page["data"][0]["submissions"].as_array().unwrap().len(), 1);
    args["sections"] = json!([]);
    args["budget_bytes"] = json!(4000);
    assert!(invoke(&tool, args, f.ctx()).await.0);
}

#[tokio::test]
async fn work_inspect_over_limit_recommends_narrowing_the_selection() {
    let f = Fixture::new().await;
    let (work, _, _) = submitted_work(&f, "x".repeat(WORK_CONTEXT_BYTES_LIMIT)).await;
    let tool = f.tool("work_inspect");
    let mut args = json!({
        "ids":[work], "depth":0, "sections":["submissions"],
        "budget_bytes":WORK_CONTEXT_BYTES_LIMIT, "fixed_commit":null
    });
    let (ok, error) = invoke(&tool, args.clone(), f.ctx()).await;
    assert!(!ok);
    assert_eq!(error["status_code"], 422);
    assert_eq!(error["largest_section"], "submissions");
    assert!(error["minimum_budget_bytes"].as_u64().unwrap() > WORK_CONTEXT_BYTES_LIMIT as u64);
    assert!(error["hint"].as_str().unwrap().contains("sections=[]"));
    args["sections"] = json!([]);
    assert!(invoke(&tool, args.clone(), f.ctx()).await.0);

    args["budget_bytes"] = json!(128);
    let (ok, base) = invoke(&tool, args.clone(), f.ctx()).await;
    assert!(!ok);
    assert_eq!(base["largest_section"], "ticket");
    args["budget_bytes"] = json!(WORK_CONTEXT_BYTES_LIMIT + 1);
    let (ok, invalid) = invoke(&tool, args, f.ctx()).await;
    assert!(!ok);
    assert!(invalid.get("minimum_budget_bytes").is_none());
}

#[test]
fn six_ticket_schemas_remain_bounded_and_host_fields_are_absent() {
    for &name in NAMES {
        let schema = schema::parameters(name);
        assert_eq!(schema["additionalProperties"], false);
        for forbidden in ["authority", "principal", "source", "approved", "binding"] {
            assert!(schema["properties"].get(forbidden).is_none());
        }
    }
    assert_eq!(
        schema::parameters("work_inspect")["properties"]["ids"]["maxItems"],
        32
    );
    assert_eq!(
        schema::parameters("work_update")["properties"]["operations"]["maxItems"],
        64
    );
}

#[tokio::test]
async fn registered_chat_does_not_block_typed_work_creation_or_dispatch() {
    let f = Fixture::new().await;
    let (service, user) = f
        .app
        .authority(Principal::User {
            user_id: "host-owner".into(),
        })
        .await
        .unwrap();
    for (seq, id, text) in [(1, "hello", "Hi"), (2, "status", "How is it going?")] {
        let ingress = VerifiedUserIngress::from_verified_host(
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
        service.register_user_ingress(&user, &ingress).unwrap();
    }
    let create = f.mutation(
        "create-despite-chat",
        json!([{
            "op":"create","temp_id":"work","kind":"work","parent":null,"depends_on":[],
            "contract":{"title":"One Work","objective":"One result","constraints":[],
                "acceptance":["Exact output"],"user_acceptance_required":true,"allowed_tools":["Task"]}
        }, {"op":"ready","work_id":"work"}]),
    );
    let (ok, created) = invoke(&f.tool("work_update"), create, f.ctx()).await;
    assert!(ok, "{created}");
    let work = &created["receipt"]["ids"]["work"];
    let start = f.mutation(
        "dispatch-despite-chat",
        json!([{"op":"start","work_id":work,"temp_id":"assignment","workspace":null}]),
    );
    let (ok, dispatched) = invoke(&f.tool("work_dispatch"), start, f.ctx()).await;
    assert!(ok, "{dispatched}");
    assert_eq!(dispatched["status"], "accepted_for_dispatch");
    let snapshot = service.published().unwrap().1;
    let assignment_id = dispatched["receipt"]["ids"]["assignment"].as_str().unwrap();
    assert!(snapshot.assignments.contains_key(assignment_id));
    assert!(snapshot.resolutions.values().all(|r| r.proposal.is_none()));
}

#[tokio::test]
async fn current_admitted_human_can_create_work_behind_older_chat_and_ahead_of_queued_input() {
    use bamboo_domain::{
        SessionMessageBody, SessionMessageContent, SessionMessageEnvelope, SessionMessageId,
        SessionMessageKind, SessionMessageSource,
    };

    let f = Fixture::new().await;
    let (service, user) = f
        .app
        .authority(Principal::User {
            user_id: "host-owner".into(),
        })
        .await
        .unwrap();
    let mut admitted = f.session.clone();
    for (seq, id, text) in [
        (1, "hello", "Hi"),
        (2, "draft", "Create a draft"),
        (3, "queued", "Queued future input"),
    ] {
        let ingress = VerifiedUserIngress::from_verified_host(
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
        service.register_user_ingress(&user, &ingress).unwrap();
        if id != "queued" {
            let envelope = SessionMessageEnvelope {
                id: SessionMessageId::parse(id).unwrap(),
                source: SessionMessageSource::User,
                target_session_id: admitted.id.clone(),
                kind: SessionMessageKind::UserInput,
                body: SessionMessageBody::Content(SessionMessageContent::text(text)),
                created_at: chrono::Utc::now(),
                thread_id: None,
                in_reply_to: None,
                attempt: None,
                correlation_id: None,
            };
            admitted.add_message(envelope.to_provider_message().unwrap());
        }
    }
    f.storage.save_session(&admitted).await.unwrap();
    let tool = f.tool("work_overview");
    let (ok, overview) = invoke(&tool, json!({}), f.ctx()).await;
    assert!(ok, "{overview}");
    assert_eq!(overview["pending_message"]["input"]["message_id"], "draft");
    assert_eq!(
        overview["data"]["pending_ingress"],
        json!({"count":3,"oldest":{"message_id":"hello","proposal_saved":false}})
    );
    let request = json!({"message_id":"draft","proposal":{"groups":[{
        "group_id":"create","item_ids":["report"],"source_quote":"Create a draft",
        "clarification":null,"operations":[{"op":"create","temp_id":"report","kind":"work",
            "parent":null,"depends_on":[],"contract":{"title":"Report","objective":"A short report",
            "constraints":[],"acceptance":["Report included"],"user_acceptance_required":true,
            "allowed_tools":["Task"]}}]
    }]}});
    let (ok, resolved) = invoke(&f.tool("work_update"), request, f.ctx()).await;
    assert!(ok, "{resolved}");
    assert_eq!(resolved["resolution"]["groups"][0]["status"], "committed");
    assert!(invoke(&tool, json!({}), f.ctx()).await.1["pending_message"].is_null());
    let (ok, earlier) = invoke(&tool, json!({"message_id":"hello"}), f.ctx()).await;
    assert!(ok, "{earlier}");
    assert_eq!(earlier["pending_message"]["input"]["message_id"], "hello");
    assert_eq!(earlier["data"]["pending_ingress"]["count"], 2);
    let snapshot = service.published().unwrap().1;
    assert_eq!(snapshot.tickets.len(), 1);
    assert!(snapshot.resolutions["hello"].proposal.is_none());
    assert!(snapshot.resolutions["queued"].basis.is_none());
}

#[tokio::test]
async fn canonical_human_requires_whole_proposal_and_zero_groups_remain_resolved() {
    let f = Fixture::new().await;
    let (service, user) = f
        .app
        .authority(Principal::User {
            user_id: "host-owner".into(),
        })
        .await
        .unwrap();
    let ingress = VerifiedUserIngress::from_verified_host(
        "hello".into(),
        HumanIngressRecord {
            user_id: "host-owner".into(),
            source_ingress_seq: 1,
            text: "你好".into(),
            thread_id: None,
            in_reply_to: None,
            correlation_id: None,
        },
    )
    .unwrap();
    service.register_user_ingress(&user, &ingress).unwrap();
    let seq = service.published().unwrap().1.seq;
    let mut read_only = f.ctx();
    read_only.plan_read_only = true;
    let select = json!({"message_id":"hello"});
    assert!(
        invoke(&f.tool("work_overview"), select.clone(), read_only)
            .await
            .0
    );
    assert_eq!(
        service.published().unwrap().1.seq,
        seq,
        "Plan reads cannot pin/publish a message basis"
    );
    let overview = invoke(&f.tool("work_overview"), select, f.ctx()).await;
    assert_eq!(
        overview.1["pending_message"]["input"]["human"]["text"],
        "你好"
    );
    let args = json!({"message_id":"hello","proposal":{"groups":[]}});
    let resolved = invoke(&f.tool("work_update"), args.clone(), f.ctx()).await;
    assert!(resolved.0);
    let seq = service.published().unwrap().1.seq;
    assert_eq!(
        invoke(&f.tool("work_update"), args, f.ctx()).await,
        resolved
    );
    assert_eq!(service.published().unwrap().1.seq, seq);
    let (_, overview) = invoke(&f.tool("work_overview"), json!({}), f.ctx()).await;
    assert_eq!(
        overview["data"]["pending_ingress"],
        json!({"count":0,"oldest":null})
    );
    assert_eq!(service.published().unwrap().1.tickets.len(), 0);
}

#[tokio::test]
async fn semantic_proposal_preserves_independent_group_results_and_no_json_user_grant() {
    let f = Fixture::new().await;
    let (service, user) = f
        .app
        .authority(Principal::User {
            user_id: "host-owner".into(),
        })
        .await
        .unwrap();
    service
        .register_user_ingress(
            &user,
            &VerifiedUserIngress::from_verified_host(
                "mixed".into(),
                HumanIngressRecord {
                    user_id: "host-owner".into(),
                    source_ingress_seq: 1,
                    text: "创建报告；那个先等等".into(),
                    thread_id: None,
                    in_reply_to: None,
                    correlation_id: None,
                },
            )
            .unwrap(),
        )
        .unwrap();
    let args = json!({"message_id":"mixed","proposal":{"groups":[
        {"group_id":"create","item_ids":["report"],"source_quote":"创建报告","clarification":null,"operations":[{"op":"create","temp_id":"report","kind":"work","parent":null,"depends_on":[],"contract":{"title":"报告","objective":"一份报告","constraints":[],"acceptance":["证据"],"user_acceptance_required":true,"allowed_tools":["Task"]}}]},
        {"group_id":"ambiguous","item_ids":["pause"],"source_quote":"那个先等等","operations":[],"clarification":"请指定需要暂停的 Work"}
    ]}});
    let result = invoke(&f.tool("work_update"), args.clone(), f.ctx()).await;
    assert!(result.0);
    assert_eq!(result.1["resolution"]["groups"][0]["status"], "committed");
    assert_eq!(
        result.1["resolution"]["groups"][1]["status"],
        "needs_clarification"
    );
    assert_eq!(service.published().unwrap().1.tickets.len(), 1);
    let mut forged = args;
    forged["user_id"] = json!("someone-else");
    assert_eq!(
        invoke(&f.tool("work_update"), forged, f.ctx()).await.1["status_code"],
        422
    );
}

#[tokio::test]
async fn model_raw_contracts_require_user_acceptance_on_both_mutation_tools() {
    for name in ["work_update", "work_dispatch"] {
        let f = Fixture::new().await;
        let tool = f.tool(name);
        let mut contract = json!({"title":"A","objective":"result","constraints":[],"acceptance":["evidence"],"user_acceptance_required":false,"allowed_tools":["Task"]});
        let create = json!({"op":"create","temp_id":"work","kind":"work","parent":null,"depends_on":[],"contract":contract});
        let before = f.app.service().unwrap().published().unwrap();
        assert!(matches!(
            tool.call(f.mutation("false-create", json!([create])), &f.ctx())
                .await,
            Err(Error::ScopeDenied(_))
        ));
        assert_eq!(
            canonical_bytes(&f.app.service().unwrap().published().unwrap()).unwrap(),
            canonical_bytes(&before).unwrap()
        );
        contract["user_acceptance_required"] = json!(true);
        let create = json!({"op":"create","temp_id":"work","kind":"work","parent":null,"depends_on":[],"contract":contract});
        let result = f
            .tool("work_update")
            .call(f.mutation("true-create", json!([create])), &f.ctx())
            .await
            .unwrap();
        let work = result["receipt"]["ids"]["work"].as_str().unwrap();
        let before = f.app.service().unwrap().published().unwrap();
        contract["user_acceptance_required"] = json!(false);
        let update = json!({"op":"update_contract","work_id":work,"contract":contract});
        assert!(matches!(
            tool.call(f.mutation("false-steer", json!([update])), &f.ctx())
                .await,
            Err(Error::ScopeDenied(_))
        ));
        assert_eq!(
            canonical_bytes(&f.app.service().unwrap().published().unwrap()).unwrap(),
            canonical_bytes(&before).unwrap()
        );
        contract["user_acceptance_required"] = json!(true);
        contract["objective"] = json!("updated result");
        let update = json!({"op":"update_contract","work_id":work,"contract":contract});
        assert!(f
            .tool("work_update")
            .call(f.mutation("true-steer", json!([update])), &f.ctx())
            .await
            .is_ok());
    }
}

#[tokio::test]
async fn verified_typed_user_can_explicitly_choose_supervisor_acceptance() {
    let f = Fixture::new().await;
    let (service, authority) = f
        .app
        .authority(Principal::User {
            user_id: "host-owner".into(),
        })
        .await
        .unwrap();
    let contract = Contract {
        title: "typed".into(),
        objective: "result".into(),
        constraints: vec![],
        acceptance: vec!["evidence".into()],
        user_acceptance_required: false,
        allowed_tools: std::collections::BTreeSet::from(["Task".into()]),
    };
    let create = service
        .prepare_command(
            &authority,
            "typed-false-create",
            vec![Operation::Create {
                temp_id: "work".into(),
                kind: TicketKind::Work,
                parent: None,
                contract: contract.clone(),
                depends_on: Default::default(),
            }],
        )
        .unwrap();
    let receipt = f
        .app
        .update(authority.principal().clone(), &create)
        .await
        .unwrap();
    let id = &receipt.ids["work"];
    let mut changed = contract;
    changed.objective = "typed update".into();
    let update = service
        .prepare_command(
            &authority,
            "typed-false-update",
            vec![Operation::UpdateContract {
                work_id: id.clone(),
                contract: changed,
            }],
        )
        .unwrap();
    f.app
        .update(authority.principal().clone(), &update)
        .await
        .unwrap();
    assert!(
        !service.published().unwrap().1.tickets[id]
            .contract
            .user_acceptance_required
    );
}

#[test]
fn all_model_contract_schema_branches_require_user_acceptance() {
    fn inspect(value: &Value, count: &mut usize) {
        if let Some(contract) = value
            .get("properties")
            .and_then(|p| p.get("user_acceptance_required"))
        {
            assert_eq!(contract["const"], true);
            *count += 1;
        }
        match value {
            Value::Object(values) => values.values().for_each(|v| inspect(v, count)),
            Value::Array(values) => values.iter().for_each(|v| inspect(v, count)),
            _ => {}
        }
    }
    let mut count = 0;
    inspect(&schema::parameters("work_update"), &mut count);
    inspect(&schema::parameters("work_dispatch"), &mut count);
    assert!(
        count >= 4,
        "must cover both semantic Create/Steer and raw Create/UpdateContract"
    );
}

struct EmptyExecutor;
#[async_trait::async_trait]
impl ToolExecutor for EmptyExecutor {
    async fn execute(
        &self,
        _call: &bamboo_agent_core::tools::ToolCall,
    ) -> std::result::Result<
        bamboo_agent_core::tools::ToolResult,
        bamboo_agent_core::tools::ToolError,
    > {
        Err(bamboo_agent_core::tools::ToolError::Execution(
            "unknown tool".into(),
        ))
    }
    fn list_tools(&self) -> Vec<bamboo_agent_core::tools::ToolSchema> {
        vec![]
    }
}

async fn execute_overlay(
    tools: &dyn ToolExecutor,
    name: &str,
    session: Option<&Session>,
) -> (bool, Value) {
    let call = bamboo_agent_core::tools::ToolCall {
        id: format!("call_{name}"),
        tool_type: "function".into(),
        function: bamboo_agent_core::tools::FunctionCall {
            name: name.into(),
            arguments: "{}".into(),
        },
    };
    let mut ctx = bamboo_agent_core::tools::ToolExecutionContext::none(&call.id);
    if let Some(session) = session {
        ctx.session_id = Some(&session.id);
        ctx.executing_supervisor =
            ExecutingSupervisorObservation::capture_from_executing_session(session);
    }
    let result = tools.execute_with_context(&call, ctx).await.unwrap();
    (
        result.success,
        serde_json::from_str(&result.result).unwrap(),
    )
}

#[tokio::test]
async fn ticket_tools_hot_after_scope_initialization_preserve_ordinary_root_denial() {
    let root = tempfile::tempdir().unwrap();
    let storage = Arc::new(SessionStoreV2::new(root.path().join("host")).await.unwrap());
    storage
        .get_or_create_default_supervisor("model")
        .await
        .unwrap();
    let mut session = storage
        .load_session(DEFAULT_SUPERVISOR_SESSION_ID)
        .await
        .unwrap()
        .unwrap();
    session.set_root_orchestration_only(true).unwrap();
    storage.save_session(&session).await.unwrap();
    let config: Config =
        serde_json::from_value(json!({"features":{"ticket_mutation":true}})).unwrap();
    let config = Arc::new(RwLock::new(config));
    let app = Arc::new(TicketApplication::open(root.path(), storage.clone(), config.clone()).await);
    let tools = overlay(Arc::new(EmptyExecutor), app.clone());
    let names = || {
        tools
            .list_tools()
            .into_iter()
            .map(|schema| schema.function.name)
            .collect::<std::collections::BTreeSet<_>>()
    };
    let expected_names = std::collections::BTreeSet::from([
        "project_manager_work".to_string(),
        "work_overview".to_string(),
        "work_search".to_string(),
        "work_inspect".to_string(),
        "work_changes".to_string(),
        "work_update".to_string(),
        "work_dispatch".to_string(),
        "work_project_manager".to_string(),
        #[cfg(unix)]
        "work_review".to_string(),
    ]);
    assert_eq!(names(), expected_names);
    assert!(app.service().is_err());
    assert_eq!(app.status().await["can_initialize"], true);
    let scope_root = root
        .path()
        .join("tickets")
        .join(session.supervisor_incarnation_id().unwrap().to_string());
    let stored_before =
        serde_json::to_value(storage.load_session(&session.id).await.unwrap()).unwrap();
    let config_before = serde_json::to_value(&*config.read().await).unwrap();
    let mut ordinary = Session::new("ordinary-ultra", "model");
    ordinary.set_root_orchestration_only(true).unwrap();
    for &name in NAMES {
        // Even a canonical executing Supervisor cannot create a scope by
        // calling a resident definition, including the two mutation tools.
        let (ok, denied) = execute_overlay(tools.as_ref(), name, Some(&session)).await;
        assert!(!ok, "uninitialized {name} succeeded");
        assert_eq!(denied["status_code"], 503, "{name}: {denied}");
        for caller in [None, Some(&ordinary)] {
            let (ok, denied) = execute_overlay(tools.as_ref(), name, caller).await;
            assert!(!ok, "unauthorized {name} succeeded");
            assert_eq!(denied["status_code"], 403, "{name}: {denied}");
        }
    }
    assert!(
        !scope_root.exists(),
        "a tool invocation initialized a scope"
    );
    assert!(app.service().is_err());
    assert_eq!(
        serde_json::to_value(storage.load_session(&session.id).await.unwrap()).unwrap(),
        stored_before,
    );
    let payload = crate::app_state::ticket_application::ScopeInitialization {
        supervisor_session_id: session.id.clone(),
        incarnation_id: session.supervisor_incarnation_id().unwrap(),
        binding_revision: session.root_tool_authority_revision,
    };
    assert!(app
        .initialize_scope(
            Principal::User {
                user_id: "host-owner".into()
            },
            payload
        )
        .await
        .unwrap());
    assert_eq!(
        names(),
        expected_names,
        "initialization changed the catalog"
    );
    let (ok, result) = execute_overlay(tools.as_ref(), "work_overview", Some(&session)).await;
    assert!(ok);
    assert_eq!(result["data"]["work_count"], 0);
    let before = app.service().unwrap().published().unwrap().0;
    for &name in NAMES
        .iter()
        .chain(["project_manager_work", "work_project_manager"].iter())
    {
        for caller in [None, Some(&ordinary)] {
            let (ok, denied) = execute_overlay(tools.as_ref(), name, caller).await;
            assert!(!ok, "unauthorized initialized {name} succeeded");
            assert_eq!(denied["status_code"], 403, "{name}: {denied}");
        }
    }
    assert_eq!(app.service().unwrap().published().unwrap().0, before);
    assert_eq!(
        serde_json::to_value(&*config.read().await).unwrap(),
        config_before
    );
    assert_eq!(
        serde_json::to_value(storage.load_session(&session.id).await.unwrap()).unwrap(),
        stored_before,
    );
}

#[tokio::test]
async fn capability_checks_cannot_start_or_escalate_a_ticket() {
    let f = Fixture::new().await;
    let create = f.mutation(
        "create-check",
        json!([{"op":"create","temp_id":"work","kind":"work","parent":null,"depends_on":[],
            "contract":{"title":"Check","objective":"One result","constraints":[],
                "acceptance":["Recorded evidence"],"user_acceptance_required":true,"allowed_tools":["Task"]}
        }, {"op":"ready","work_id":"work"}]),
    );
    let created = f.tool("work_update").call(create, &f.ctx()).await.unwrap();
    let work = &created["receipt"]["ids"]["work"];
    let mut start = f.mutation(
        "check",
        json!([{"op":"start","work_id":work,"temp_id":"assignment","workspace":null}]),
    );
    let service = f.app.service().unwrap();
    let before = service.published().unwrap().0;
    let tool = f.tool("work_dispatch");
    let mut current = f.ctx();
    current.executing_caller = Some(Arc::new(bamboo_domain::SessionCallerReference::from(
        &f.session,
    )));
    for (execute, verify, expected) in [
        ("edit_existing", "handoff", "cannot edit"),
        ("task", "run_tests", "cannot run tests"),
        ("create_files", "handoff", "owner-declared"),
        ("task", "read_sources", "requires Read"),
        ("task", "artifact", "expected digest"),
        ("task", "handoff", "adapter unavailable"),
    ] {
        start["preflight"] = json!({"execute":[execute],"verify":[verify],"minimum_tokens":1});
        let (ok, result) = invoke(&tool, start.clone(), current.clone()).await;
        assert!(
            !ok && result["error"].as_str().unwrap().contains(expected),
            "{result}"
        );
    }
    for bad in [
        Value::Null,
        json!({}),
        json!({"execute":["task"],"verify":["handoff"],"minimum_tokens":0}),
        json!({"execute":["task"],"verify":["handoff"],"minimum_tokens":1,"authorized":true}),
    ] {
        start["preflight"] = bad;
        assert_eq!(
            invoke(&tool, start.clone(), f.ctx()).await.1["status_code"],
            422
        );
    }
    start["preflight"] = json!({"execute":["task"],"verify":["handoff"],"minimum_tokens":1});
    let mut old = f.session.clone();
    old.created_at -= chrono::Duration::seconds(1);
    let mut stale = f.ctx();
    stale.executing_caller = Some(Arc::new(bamboo_domain::SessionCallerReference::from(&old)));
    let denied = invoke(&tool, start.clone(), stale).await.1;
    assert_eq!(denied["status_code"], 403);
    assert!(denied["error"].as_str().unwrap().contains("caller changed"));
    assert_eq!(
        invoke(&tool, start.clone(), f.ctx()).await.1["status_code"],
        403
    );
    start["expected_seq"] = json!(0);
    assert_eq!(
        invoke(&tool, start.clone(), f.ctx()).await.1["status_code"],
        409
    );
    start["operations"] = json!([{"op":"cancel","work_id":work}]);
    assert_eq!(invoke(&tool, start, f.ctx()).await.1["status_code"], 422);
    assert_eq!(service.published().unwrap().0, before);
}

#[tokio::test]
async fn objective_world_is_read_only_and_bound_to_the_executing_supervisor() {
    let f = Fixture::new().await;
    let overview = f.tool("work_overview");
    let args = json!({"world":{"view":"global"}});
    let (ok, world) = invoke(&overview, args.clone(), f.ctx()).await;
    assert!(ok, "{world}");
    assert_eq!(world["data"]["view"], "global");
    assert_eq!(world["data"]["total"], 0);
    assert!(world.get("pending_message").is_none());
    assert_eq!(
        invoke(&overview, args.clone(), ToolCtx::none("worker"))
            .await
            .1["status_code"],
        403
    );
    let mixed = json!({"world":args["world"],"message_id":"input"});
    assert_eq!(
        invoke(&overview, mixed, f.ctx()).await.1["status_code"],
        422
    );
    let stale = json!({"world":{"view":"global","fixed_commit":"different"}});
    assert_eq!(
        invoke(&overview, stale, f.ctx()).await.1["status_code"],
        410
    );
    let service = f.app.service().unwrap();
    assert_eq!(world["snapshot"]["commit"], service.published().unwrap().0);
}

#[tokio::test]
async fn objective_host_excludes_late_turns_and_replays_the_current_receipt_once() {
    use bamboo_domain::{AgentRuntimeState, HumanInputMark};
    use bamboo_engine::session_app::child_completion_coordinator::HostConditions;
    use bamboo_orchestration::autonomy::{enroll, Decision};

    let f = Fixture::new().await;
    let mut args = f.mutation("goal",json!([
        {"op":"create","temp_id":"work","kind":"work","parent":null,"depends_on":[],"contract":{
            "title":"Review","objective":"Verify the result","constraints":[],
            "acceptance":["Exact output"],"user_acceptance_required":true,"allowed_tools":["Task"]}},
        {"op":"ready","work_id":"work"}
    ]));
    args["follow_progress"] = json!(true);
    let (ok, reply) = invoke(&f.tool("work_update"), args, f.ctx()).await;
    assert!(ok, "{reply}");
    let work = reply["receipt"]["ids"]["work"].as_str().unwrap();
    let service = f.app.service().unwrap();
    let before = service.published().unwrap().0;
    let now = chrono::Utc::now();
    let turn = |time| {
        let mut session = f.session.clone();
        let mut runtime = AgentRuntimeState::new("objective");
        runtime.set_last_human_input(HumanInputMark::user(time));
        session.agent_runtime_state = Some(runtime);
        enroll(&mut session, &reply.to_string());
        session
    };
    let mut current = turn(now);
    f.storage.save_session(&current).await.unwrap();
    let mut stale = turn(now - chrono::Duration::seconds(1));
    assert!(matches!(
        f.app.objective_decision(&mut stale).await,
        Decision::Stop
    ));
    let mut revoked = current.clone();
    revoked.root_tool_authority_revision += 1;
    enroll(&mut revoked, &reply.to_string());
    assert!(matches!(
        f.app.objective_decision(&mut revoked).await,
        Decision::Stop
    ));
    assert!(
        matches!(f.app.objective_decision(&mut current).await,Decision::Reconsider(text) if text.contains(work))
    );
    assert!(matches!(
        f.app.objective_decision(&mut current).await,
        Decision::Stop
    ));
    assert_eq!(service.published().unwrap().0, before);
}
