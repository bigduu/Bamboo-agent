use super::*;
use bamboo_domain::ProjectId;
use bamboo_tickets::{ScopeBinding, WorkState};

fn fixture() -> (ProjectManifest, Session, Snapshot) {
    let project = ProjectManifest::new(ProjectId::new(), "private", None, chrono::Utc::now());
    let manager = Session::new("manager", "local");
    let board = Snapshot::empty(ScopeBinding {
        scope_id: "scope".into(),
        supervisor_session_id: "private".into(),
        binding_revision: 1,
    });
    (project, manager, board)
}

fn add(board: &mut Snapshot, project: &ProjectId, id: &str) {
    board.project.links.insert(id.into(), project.clone());
    board.tickets.insert(
        id.into(),
        serde_json::from_value(json!({
            "id":id, "kind":"work", "state":"ready", "scope_id":"scope", "depends_on":[],
            "record_revision":4, "contract_revision":1, "generation":1, "updated_seq":1,
            "contract":{"title":"private title","objective":"private /tmp/secret",
                "constraints":[], "acceptance":["private"], "user_acceptance_required":true,
                "allowed_tools":["Task"]},
            "archived":false,
        }))
        .unwrap(),
    );
}

fn submit(board: &mut Snapshot, id: &str) {
    let work = board.tickets.get_mut(id).unwrap();
    work.state = WorkState::Submitted;
    work.current_submission = Some("submission".into());
    let runtime = json!({"dispatch_key":"private","spec_hash":"private","run_id":"private","session_id":"private"});
    board.assignments.insert(
        "attempt".into(),
        serde_json::from_value(json!({
            "id":"attempt","work_id":id,"generation":1,"contract_revision":1,"authority_epoch":0,
            "record_revision":1, "state":"submitted","dispatch_key":"private","runtime":runtime,
            "process_stopped":true, "dependency_inputs":[], "plan":{"plan_revision":1,"steps":[]},
            "allowed_tools":["Task"],"effects":{},"updated_seq":1,
        }))
        .unwrap(),
    );
    board.submissions.insert(
        "submission".into(),
        serde_json::from_value(json!({
            "id":"submission", "work_id":id, "assignment_id":"attempt", "generation":1,
            "contract_revision":1, "runtime":runtime, "dependency_inputs":[],
            "artifacts":[{"uri":"/private/secret","sha256":"private"}],
            "evidence":["private result"], "effects":{},"stale":false,"updated_seq":1,
        }))
        .unwrap(),
    );
}

#[test]
fn recovered_monitor_fences_unsettled_assignments_and_cannot_select_ready_work() {
    let (project, manager, mut board) = fixture();
    add(&mut board, &project.id, "submitted");
    add(&mut board, &project.id, "ready");
    submit(&mut board, "submitted");
    assert!(assignments_settled(&board, &project.id));
    let view = project_view(
        &project,
        Some(&manager),
        Some(&board),
        &[],
        Workers::default(),
        false,
    )
    .unwrap();
    assert!(view.candidates.is_empty() && view.origin.is_none());
    board
        .assignments
        .get_mut("attempt")
        .unwrap()
        .process_stopped = false;
    assert!(!assignments_settled(&board, &project.id));
    assert!(assignments_settled(&board, &ProjectId::new()));

    // Runtime recorded the stop but the submission never committed. The
    // writer changes Running to OutcomeUnknown when it reopens the ledger.
    let work = board.tickets.get_mut("submitted").unwrap();
    work.current_submission = None;
    work.active_assignment = Some("attempt".into());
    board.submissions.clear();
    use bamboo_tickets::AssignmentState;
    for (attempt, state) in [
        (AssignmentState::Running, WorkState::Active),
        (AssignmentState::OutcomeUnknown, WorkState::Blocked),
    ] {
        board.tickets.get_mut("submitted").unwrap().state = state;
        let assignment = board.assignments.get_mut("attempt").unwrap();
        assignment.state = attempt;
        assignment.process_stopped = true;
        assert!(assignment.resources_settled());
        assert!(!assignments_settled(&board, &project.id));
    }
}

#[test]
fn uninitialized_or_empty_is_not_delivery_and_explicit_ids_fail_closed() {
    let (project, manager, mut board) = fixture();
    let view = |board: Option<&Snapshot>, ids: &[String]| {
        project_view(
            &project,
            Some(&manager),
            board,
            ids,
            Workers::default(),
            true,
        )
    };
    let empty = view(None, &[]).unwrap();
    assert_eq!(empty.data["board"], "unavailable");
    assert!(!empty.accepted && empty.candidates.is_empty());
    assert!(view(None, &["own".into()]).is_err());
    assert_eq!(view(Some(&board), &[]).unwrap().data["board"], "empty");
    add(&mut board, &project.id, "own");
    add(&mut board, &ProjectId::new(), "foreign");
    let first = view(Some(&board), &[]).unwrap();
    assert_eq!(first.candidates, [("own".to_string(), 4)]);
    assert!(!first.data.to_string().contains("private"));
    assert!(!first.data.to_string().contains("foreign"));
    board.seq += 1;
    board.tickets.get_mut("foreign").unwrap().state = WorkState::Blocked;
    assert_eq!(first.marker, view(Some(&board), &[]).unwrap().marker);
    assert!(view(Some(&board), &["own".into(), "foreign".into()]).is_err());
    board.tickets.get_mut("own").unwrap().archived = true;
    assert!(view(Some(&board), &["own".into()]).is_err());
    assert!(view(Some(&board), &[]).unwrap().candidates.is_empty());
    board.project.links.remove("own");
    board.tickets.get_mut("own").unwrap().archived = false;
    assert!(view(Some(&board), &["own".into()]).is_err());
    let secret = "0123456789abcdef".repeat(2);
    add(&mut board, &project.id, &secret);
    assert!(view(Some(&board), std::slice::from_ref(&secret)).is_err());
    board.project.links.remove(&secret);
    add(&mut board, &project.id, "/private/key");
    assert!(view(Some(&board), &[]).is_err());
}

#[test]
fn acceptance_requires_the_current_settled_submission_and_whole_scope() {
    let (project, manager, mut board) = fixture();
    let view = |board: &Snapshot, ids: &[String]| {
        project_view(
            &project,
            Some(&manager),
            Some(board),
            ids,
            Workers::default(),
            true,
        )
        .unwrap()
    };
    add(&mut board, &project.id, "upstream");
    add(&mut board, &project.id, "dependent");
    board
        .tickets
        .get_mut("dependent")
        .unwrap()
        .depends_on
        .insert("upstream".into());
    let downstream = ["dependent".into()];
    let upstream = ["upstream".into()];
    let waiting = view(&board, &downstream);
    assert!(waiting.candidates.is_empty());
    assert_eq!(waiting.data["tickets"][0]["blocker"], "dependencies");
    submit(&mut board, "upstream");
    let submitted = view(&board, &upstream);
    assert!(submitted.counts.needs_attention && !submitted.accepted);
    assert!(!submitted.data.to_string().contains("private"));
    let work = board.tickets.get_mut("upstream").unwrap();
    work.state = WorkState::Accepted;
    work.accepted_submission = work.current_submission.clone();
    assert!(view(&board, &upstream).accepted);
    assert!(!view(&board, &[]).accepted);
    let unlocked = view(&board, &downstream);
    assert_ne!(waiting.marker, unlocked.marker);
    assert_eq!(unlocked.candidates, [("dependent".to_string(), 4)]);
    assert!(!unlocked.data.to_string().contains("upstream"));
    board
        .assignments
        .get_mut("attempt")
        .unwrap()
        .process_stopped = false;
    assert!(!view(&board, &upstream).accepted);
    assert!(view(&board, &downstream).candidates.is_empty());
    board
        .assignments
        .get_mut("attempt")
        .unwrap()
        .process_stopped = true;
    board.submissions.get_mut("submission").unwrap().stale = true;
    let stale = view(&board, &upstream);
    assert!(!stale.accepted && stale.counts.needs_attention);
    assert_eq!(stale.data["tickets"][0]["state"], "acceptance_unverified");
}

#[test]
fn only_implicit_scope_ignores_settled_cancelled_history_and_an_empty_board_never_passes() {
    let (project, manager, mut board) = fixture();
    let view = |board: &Snapshot, ids: &[String]| {
        project_view(
            &project,
            Some(&manager),
            Some(board),
            ids,
            Workers::default(),
            true,
        )
        .unwrap()
    };
    add(&mut board, &project.id, "obsolete");
    board.tickets.get_mut("obsolete").unwrap().state = WorkState::Cancelled;
    let empty = view(&board, &[]);
    assert!(!empty.accepted);
    assert_eq!(empty.counts.ticket_count, 0);
    let explicit = view(&board, &["obsolete".into()]);
    assert!(!explicit.accepted && explicit.counts.needs_attention);
    assert_eq!(explicit.data["tickets"][0]["blocker"], "cancelled");
    add(&mut board, &project.id, "current");
    submit(&mut board, "current");
    let ticket = board.tickets.get_mut("current").unwrap();
    ticket.state = WorkState::Accepted;
    ticket.accepted_submission = ticket.current_submission.clone();
    assert!(view(&board, &[]).accepted);
    assert!(!view(&board, &["current".into(), "obsolete".into()]).accepted);
    let mut pending = board.assignments["attempt"].clone();
    pending.id = "cancelling".into();
    pending.work_id = "obsolete".into();
    pending.process_stopped = false;
    board.assignments.insert(pending.id.clone(), pending);
    assert!(!view(&board, &[]).accepted);
}

#[test]
fn only_one_settled_correction_and_no_start_for_pending_human_input() {
    let (project, manager, mut board) = fixture();
    let view = |board: &Snapshot| {
        project_view(
            &project,
            Some(&manager),
            Some(board),
            &[],
            Workers::default(),
            true,
        )
        .unwrap()
    };
    add(&mut board, &project.id, "own");
    submit(&mut board, "own");
    let card = board.tickets.get_mut("own").unwrap();
    card.state = WorkState::Ready;
    card.current_submission = None;
    let ready = view(&board);
    assert_eq!(ready.candidates.len(), 1);
    assert_eq!(ready.data["tickets"][0]["rework"], "returned_or_reopened");
    board.requests.insert("request".into(), serde_json::from_value(json!({
        "id":"request","work_id":"own","generation":1,"contract_revision":1,"prompt_revision":1,
        "kind":{"kind":"approval","action":{"kind":"private","target":"private","data_hash":"private",
            "permissions":[],"risk":"private"},"fingerprint":"private"},
        "prompt":"private", "status":"open","updated_seq":3,
    })).unwrap());
    let approval = view(&board);
    assert!(approval.counts.needs_attention && approval.candidates.is_empty());
    assert_eq!(approval.data["tickets"][0]["open_approvals"], 1);
    assert!(!approval.data.to_string().contains("private"));
    board.requests.get_mut("request").unwrap().updated_seq += 1;
    let replacement = view(&board);
    assert_ne!(approval.attention, replacement.attention);
    add(&mut board, &project.id, "unrelated");
    assert_eq!(replacement.attention, view(&board).attention);
    board.project.links.remove("unrelated");
    board.requests.get_mut("request").unwrap().generation = 0;
    assert_eq!(ready.marker, view(&board).marker);
    let mut older = board.submissions["submission"].clone();
    older.generation = 0;
    older.id = "older".into();
    board.submissions.insert(older.id.clone(), older);
    let repeat = view(&board);
    assert!(repeat.candidates.is_empty() && repeat.counts.needs_attention);
}

#[test]
fn omitted_rows_still_affect_the_marker_but_are_not_candidates() {
    let (project, manager, mut board) = fixture();
    for index in 0..=MAX_TICKETS {
        add(&mut board, &project.id, &format!("w{index:02}"));
    }
    let view = |board: &Snapshot| {
        project_view(
            &project,
            Some(&manager),
            Some(board),
            &[],
            Workers::default(),
            true,
        )
        .unwrap()
    };
    let page = view(&board);
    assert_eq!(page.data["omitted_tickets"], 1);
    assert_eq!(page.candidates.len(), MAX_TICKETS);
    assert!(!page.candidates.iter().any(|(id, _)| id == "w12"));
    assert!(serde_json::to_vec(&page.data).unwrap().len() <= MAX_BYTES);
    board.tickets.get_mut("w12").unwrap().record_revision += 1;
    let next = view(&board);
    assert_eq!(page.data, next.data);
    assert_ne!(page.marker, next.marker);
    board.tickets.get_mut("w12").unwrap().state = WorkState::Blocked;
    let urgent = view(&board);
    assert!(urgent.counts.needs_attention);
    assert_eq!(urgent.data["tickets"][0]["blocker"], "blocked");
    assert_eq!(urgent.candidates.len(), MAX_TICKETS - 1);
}
