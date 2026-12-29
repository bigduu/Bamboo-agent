use super::*;
use bamboo_config::Config;
use bamboo_domain::{
    LedgerRecordChange, LedgerRecordChangeKind, RecordActor, RecordStatus, Storage,
};
use bamboo_storage::SessionStoreV2;
use bamboo_tickets::{
    Action, Artifact, Assignment, AssignmentState, BlockReason, Contract, LocalPlan, Operation,
    RuntimeReceipt, Submission, TicketKind,
};
use std::{path::Path, sync::Arc};
use tokio::sync::RwLock;

fn anchor() -> DateTime<Utc> {
    "2026-12-28T06:00:00Z".parse().unwrap()
}

fn item(name: &str) -> LedgerRecord {
    LedgerRecord::new(name, RecordKind::Todo, name)
}

#[test]
fn only_global_ledger_changes_signal_a_refresh() {
    let mut event = ChangeEvent {
        seq: 1,
        ts: anchor(),
        session_id: None,
        event: AgentEvent::SessionHistoryCommitted {
            session_id: "other".into(),
        },
    };
    assert!(!changed(&event));
    for (scope, project_key, refresh) in [
        (LedgerScope::Global, None, true),
        (LedgerScope::Global, Some("mixed".into()), false),
        (LedgerScope::Project, Some("project".into()), false),
    ] {
        event.event = AgentEvent::LedgerRecordChanged {
            change: LedgerRecordChange {
                record_id: "record".into(),
                revision: anchor(),
                kind: LedgerRecordChangeKind::Cancelled,
                scope,
                project_key,
            },
        };
        assert_eq!(changed(&event), refresh);
    }
}

#[test]
fn deadlines_cross_stable_thresholds_independently_of_reminders() {
    let due = anchor();
    let mut task = item("task");
    task.time.due_at = Some(due);
    task.time.remind_at = vec![due - Duration::hours(30)];
    let read = |now| agenda(std::iter::once(&task), now);
    let before = read(due - Duration::hours(24));
    assert_eq!(before["items"][0]["due_soon"], false);
    let soon = read(due - Duration::hours(23));
    assert_eq!(soon, read(due - Duration::minutes(1)));
    assert_eq!(soon["items"][0]["due_soon"], true);
    assert_eq!(soon["items"][0]["overdue"], false);
    assert_eq!(soon["items"][0]["due_at"], "2026-12-28T06:00:00Z");
    assert_eq!(read(due)["items"][0]["overdue"], false);
    assert_eq!(
        read(due + Duration::seconds(1))["items"][0]["overdue"],
        true
    );
    task.time.due_at = None;
    let past_alert = agenda(std::iter::once(&task), due);
    assert_eq!(past_alert["items"][0]["overdue"], false);
    assert_eq!(past_alert["items"][0]["due_soon"], false);
}

#[test]
fn only_confirmed_personal_items_are_ranked_before_capping_the_result() {
    let mut soon = item("soon");
    soon.time.starts_at = Some(anchor() + Duration::hours(1));
    let mut waiting = item("waiting");
    waiting.relations.waiting_for = Some("Jules".into());
    let mut later = item("later");
    later.time.due_at = Some(anchor() + Duration::days(3));
    let mut project = item("private");
    project.scope = LedgerScope::Project;
    let mut mixed = item("private");
    mixed.project_key = Some("private".into());
    let mut closed = item("private");
    closed.status = RecordStatus::Done;
    let mut suggestion = item("private");
    suggestion.source.created_by = RecordActor::Extractor;
    suggestion.tags.push("suggested".into());
    let mut rows = vec![project, mixed, closed, suggestion, later, waiting, soon];
    rows.extend((0..20).map(|i| item(&format!("other-{i:02}"))));
    let page = agenda(rows.iter(), anchor());
    assert_eq!(page, agenda(rows.iter().rev(), anchor()));
    assert_eq!(page["items"][0]["title"], "soon");
    assert_eq!(page["items"][1]["waiting_for"], "Jules");
    assert_eq!(page["items"][2]["title"], "later");
    assert_eq!(page["total"], 23);
    assert_eq!(page["items"].as_array().unwrap().len(), MAX_ITEMS);
    assert_eq!(page["omitted_count"], 23 - MAX_ITEMS);
    assert_eq!(page["truncated"], true);
    assert!(!page.to_string().contains("private"));
}

#[test]
fn limit_encoded_bytes_and_check_credentials_before_clipping() {
    let rows: Vec<_> = (0..MAX_ITEMS)
        .map(|i| {
            let mut row = item(&format!("row-{i}"));
            row.title = "会议".repeat(70);
            row.relations.waiting_for = Some("日程".repeat(70));
            row
        })
        .collect();
    let page = agenda(rows.iter(), anchor());
    let returned = page["items"].as_array().unwrap().len();
    assert!((1..MAX_ITEMS).contains(&returned));
    assert_eq!(page["omitted_count"], MAX_ITEMS - returned);
    assert!(page.to_string().len() <= MAX_BYTES);
    let clipped = agenda(rows.iter().take(1), anchor());
    assert_eq!(clipped["truncated"], true);
    assert_eq!(clipped["omitted_count"], 0);
    assert_eq!(
        labels("Password", Some("reset to hunter2")).1.as_deref(),
        Some("[redacted]")
    );
    assert_eq!(labels(&"a".repeat(2049), None).0, "[redacted]");
}

async fn host(root: &Path) -> (TicketApplication, Arc<SessionStoreV2>) {
    let storage = Arc::new(SessionStoreV2::new(root.join("host")).await.unwrap());
    let config: Config = serde_json::from_value(json!({
        "provider":"openai", "features":{"ticket_mutation":true},
        "providers":{"openai":{"api_key":"fixture","model":"fixture-model"}}
    }))
    .unwrap();
    let app = TicketApplication::open(root, storage.clone(), Arc::new(RwLock::new(config))).await;
    (app, storage)
}

#[tokio::test]
async fn reads_only_global_headers_and_never_uses_a_session_as_inbox() {
    let root = tempfile::tempdir().unwrap();
    let ledger = LedgerStore::new(root.path());
    let (app, _) = host(root.path()).await;
    let mut task = item("visible");
    task.source.excerpt = Some("private source".into());
    task.tags = vec!["private tag".into()];
    ledger
        .write_record(task, Some("private body".into()))
        .await
        .unwrap();
    let mut project = item("private");
    project.scope = LedgerScope::Project;
    project.project_key = Some("project".into());
    ledger.write_record(project, None).await.unwrap();
    let page = observe(&ledger, &app, &Source::Agenda, anchor())
        .await
        .unwrap();
    assert_eq!(page["total"], 1);
    assert_eq!(page["items"][0]["title"], "visible");
    assert_eq!(page["truncated"], false);
    assert!(!page.to_string().contains("private"));
    assert!(observe(&ledger, &app, &Source::Inbox, anchor())
        .await
        .is_err());
}

fn create(name: &str, kind: TicketKind) -> Operation {
    Operation::Create {
        temp_id: name.into(),
        kind,
        parent: None,
        contract: Contract {
            title: name.into(),
            objective: "private objective".into(),
            constraints: vec![],
            acceptance: vec!["private criteria".into()],
            user_acceptance_required: true,
            allowed_tools: ["Task".into()].into_iter().collect(),
        },
        depends_on: Default::default(),
    }
}

#[tokio::test]
async fn ticket_is_scoped_to_verified_supervisor_and_only_current_requests() {
    let root = tempfile::tempdir().unwrap();
    let ledger = LedgerStore::new(root.path());
    let (app, storage) = host(root.path()).await;
    let (service, authority) = app
        .authority(Principal::User {
            user_id: "host-owner".into(),
        })
        .await
        .unwrap();
    let command = service
        .prepare_command(
            &authority,
            "create",
            vec![
                create("report", TicketKind::Work),
                create("private-other", TicketKind::Work),
                create("goal", TicketKind::Goal),
            ],
        )
        .unwrap();
    let ids = service.execute(&authority, &command).unwrap().ids;
    let id = &ids["report"];
    let cmd = service
        .prepare_command(
            &authority,
            "ask",
            vec![Operation::Ask {
                work_id: id.clone(),
                temp_id: "decision".into(),
                prompt: "private prompt".into(),
                action: Some(Action {
                    kind: "fixture".into(),
                    target: "private target".into(),
                    data_hash: bamboo_tickets::content_hash(b"private"),
                    amount: None,
                    permissions: Default::default(),
                    risk: "private risk".into(),
                }),
            }],
        )
        .unwrap();
    let request_id = service.execute(&authority, &cmd).unwrap().ids["decision"].clone();
    let source = Source::Ticket {
        ticket_id: id.clone(),
    };
    let (commit, mut board) = service.published().unwrap();
    let facts = observe(&ledger, &app, &source, anchor()).await.unwrap();
    assert_eq!(service.published().unwrap().0, commit);
    assert_eq!(facts["title"], "report");
    assert_eq!(facts["open_approvals"], 1);
    assert_eq!(facts["accepted"], false);
    assert!(!facts.to_string().contains("private"));
    assert!(ticket(&board, "missing").is_err());
    assert!(ticket(&board, &ids["goal"]).is_err());
    board
        .requests
        .get_mut(&request_id)
        .unwrap()
        .contract_revision += 1;
    assert_eq!(ticket(&board, id).unwrap()["open_approvals"], 0);
    let work = board.tickets.get_mut(id).unwrap();
    work.state = WorkState::Blocked;
    work.expected_completion_at = Some("2026-12-28T14:00:00+08:00".into());
    work.blocked = Some(BlockReason {
        reason: "Waiting for review".into(),
        resume_state: WorkState::Ready,
    });
    let facts = ticket(&board, id).unwrap();
    assert_eq!(facts["blocked"], true);
    assert_eq!(facts["block_reason"], "Waiting for review");
    assert_eq!(facts["expected_completion_at"], "2026-12-28T06:00:00Z");
    board.tickets.get_mut(id).unwrap().scope_id = "other".into();
    assert!(ticket(&board, id).is_err());

    storage
        .delete_session(DEFAULT_SUPERVISOR_SESSION_ID)
        .await
        .unwrap();
    storage
        .get_or_create_default_supervisor("replacement")
        .await
        .unwrap();
    assert!(observe(&ledger, &app, &source, anchor()).await.is_err());
}

#[tokio::test]
async fn only_current_stopped_and_accepted_work_proves_delivery() {
    let root = tempfile::tempdir().unwrap();
    let (app, _) = host(root.path()).await;
    let (service, authority) = app
        .authority(Principal::User {
            user_id: "host-owner".into(),
        })
        .await
        .unwrap();
    let cmd = service
        .prepare_command(&authority, "seed", vec![create("report", TicketKind::Work)])
        .unwrap();
    let id = service.execute(&authority, &cmd).unwrap().ids["report"].clone();
    // Synthetic facts on a detached snapshot, never a real dispatch.
    let (_, mut board) = service.published().unwrap();
    let work = board.tickets.get_mut(&id).unwrap();
    work.state = WorkState::Accepted;
    work.current_submission = Some("result".into());
    work.accepted_submission = Some("result".into());
    let runtime = RuntimeReceipt {
        dispatch_key: "private".into(),
        spec_hash: "private".into(),
        run_id: "private".into(),
        session_id: "private".into(),
    };
    board.assignments.insert(
        "attempt".into(),
        Assignment {
            id: "attempt".into(),
            work_id: id.clone(),
            generation: work.generation,
            contract_revision: work.contract_revision,
            authority_epoch: board.authority_epoch,
            record_revision: 1,
            state: AssignmentState::Submitted,
            dispatch_key: runtime.dispatch_key.clone(),
            runtime: Some(runtime.clone()),
            process_stopped: true,
            awaiting_request: None,
            dependency_inputs: vec![],
            plan: LocalPlan {
                plan_revision: 1,
                steps: vec![],
            },
            workspace: None,
            allowed_tools: Default::default(),
            effects: Default::default(),
            updated_seq: 1,
        },
    );
    board.submissions.insert(
        "result".into(),
        Submission {
            id: "result".into(),
            work_id: id.clone(),
            assignment_id: "attempt".into(),
            generation: work.generation,
            contract_revision: work.contract_revision,
            runtime,
            dependency_inputs: vec![],
            artifacts: vec![Artifact {
                uri: "private/file".into(),
                sha256: "private".into(),
            }],
            artifact_verification: None,
            evidence: vec!["private result".into()],
            effects: Default::default(),
            stale: false,
            updated_seq: 1,
        },
    );
    let facts = ticket(&board, &id).unwrap();
    assert_eq!(facts["accepted"], true);
    assert_eq!(facts["submission"]["evidence_count"], 1);
    assert_eq!(facts["submission"]["artifact_count"], 1);
    assert!(!facts.to_string().contains("private"));
    board
        .assignments
        .get_mut("attempt")
        .unwrap()
        .process_stopped = false;
    assert!(ticket(&board, &id).is_err());
    board.tickets.get_mut(&id).unwrap().state = WorkState::Submitted;
    board.tickets.get_mut(&id).unwrap().accepted_submission = None;
    assert_eq!(ticket(&board, &id).unwrap()["accepted"], false);
    board.submissions.get_mut("result").unwrap().stale = true;
    assert!(ticket(&board, &id).unwrap()["submission"].is_null());
}
