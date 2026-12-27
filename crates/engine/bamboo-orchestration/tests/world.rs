use bamboo_domain::ProjectId;
use bamboo_orchestration::world::{project, View, WorldRequest};
use bamboo_tickets::{Error, ScopeBinding, Snapshot, Ticket, TicketKind};
use serde_json::json;

fn ticket(id: &str, kind: TicketKind, parent: Option<&str>) -> Ticket {
    serde_json::from_value(json!({
        "id":id,"scope_id":"scope", "kind":kind,"parent":parent,"depends_on":[],
        "record_revision":1,"contract_revision":1,"generation":0,"state":"draft",
        "contract":{"title":id,"objective":"private objective","constraints":[],
            "acceptance":["private requirement"],"user_acceptance_required":true,"allowed_tools":["Task"]},
        "archived":false,"updated_seq":1
    })).unwrap()
}

fn board() -> Snapshot {
    let mut board = Snapshot::empty(ScopeBinding {
        scope_id: "scope".into(),
        supervisor_session_id: "supervisor".into(),
        binding_revision: 1,
    });
    let mut dependent = ticket("b", TicketKind::Work, Some("part"));
    dependent.depends_on.insert("a".into());
    for ticket in [
        ticket("goal", TicketKind::Goal, None),
        ticket("part", TicketKind::Goal, Some("goal")),
        ticket("a", TicketKind::Work, None),
        dependent,
    ] {
        board.tickets.insert(ticket.id.clone(), ticket);
    }
    for (work, project) in [("a", "api"), ("b", "ui")] {
        board
            .project
            .links
            .insert(work.into(), ProjectId::parse(project).unwrap());
    }
    board
}

#[test]
fn manager_review_follows_consumed_inputs_and_accepted_parents() {
    use bamboo_orchestration::ticket_actions::{Action, Context};
    use bamboo_tickets::{AssignmentState, WorkState};

    let mut board = board();
    board.tickets.get_mut("a").unwrap().state = WorkState::Cancelled;
    let blocker = |board: &Snapshot| {
        Context {
            board,
            ticket: &board.tickets["a"],
            manager: true,
            mutation: true,
            dispatch: false,
        }
        .decision(Action::Reopen)
        .blocker
    };
    let review = Some("supervisor_must_review_dependents");
    assert_eq!(blocker(&board), None);
    let b = board.tickets.get_mut("b").unwrap();
    b.state = WorkState::Blocked;
    b.generation = 1;
    b.active_assignment = Some("attempt".into());
    board.assignments.insert(
        "attempt".into(),
        serde_json::from_value(json!({
            "id":"attempt", "work_id":"b", "generation":1, "contract_revision":1,
            "authority_epoch":1, "record_revision":1, "state":"cancelling",
            "dispatch_key":"key", "process_stopped":false, "updated_seq":1,
            "dependency_inputs":[{"work_id":"a", "submission_id":"source",
                "contract_revision":1, "artifact_hashes":[]}],
            "plan":{"plan_revision":0,"steps":[]}, "allowed_tools":["Task"], "effects":{}
        }))
        .unwrap(),
    );
    assert_eq!(blocker(&board), review);
    // Editing the contract does not release an attached process.
    board.tickets.get_mut("b").unwrap().contract_revision += 1;
    assert_eq!(blocker(&board), review);
    let attempt = board.assignments.get_mut("attempt").unwrap();
    attempt.process_stopped = true;
    attempt.state = AssignmentState::Cancelled;
    let b = board.tickets.get_mut("b").unwrap();
    b.active_assignment = None;
    b.state = WorkState::Ready;
    b.depends_on.clear();
    b.contract_revision += 1;
    assert_eq!(blocker(&board), None);

    let mut incomplete = board.clone();
    incomplete.tickets.remove("b");
    assert_eq!(blocker(&incomplete), review);
    board.tickets.get_mut("a").unwrap().parent = Some("goal".into());
    board.tickets.get_mut("goal").unwrap().state = WorkState::Accepted;
    assert_eq!(blocker(&board), review);
}

#[test]
fn global_objective_and_focus_keep_cross_project_dependencies_without_transcripts() {
    let board = board();
    let roots = project("head", &board, &WorldRequest::default()).unwrap();
    assert_eq!(roots.data.total, 2);
    assert_eq!(roots.data.rows[1].id, "goal");
    assert_eq!(roots.data.rows[1].outcomes, 1);
    assert_eq!(roots.data.rows[1].completed_outcomes, 0);
    assert!(!serde_json::to_string(&roots).unwrap().contains("private"));

    let mut request = WorldRequest {
        view: View::Objective,
        id: Some("goal".into()),
        ..Default::default()
    };
    let page = project("head", &board, &request).unwrap();
    assert_eq!(page.data.total, 3);
    let work = &page.data.rows[2];
    assert_eq!(work.id, "b");
    assert_eq!(work.depends_on, ["a"]);
    assert!(!work.dependencies_ready);
    assert!(!work.complete);

    request.view = View::Focus;
    request.id = Some(work.id.clone());
    let focus = project("head", &board, &request).unwrap();
    assert_eq!(focus.data.total, 2);
    assert_eq!(
        focus.data.rows[0].project_id.as_ref().unwrap().as_str(),
        "ui"
    );
    assert_eq!(
        focus.data.rows[1].project_id.as_ref().unwrap().as_str(),
        "api"
    );
}

#[test]
fn pagination_is_scoped_to_the_current_board_and_selection() {
    let board = board();
    let mut request = WorldRequest {
        limit: 1,
        ..Default::default()
    };
    let first = project("head", &board, &request).unwrap();
    assert!(first.truncated);
    assert_eq!(first.omitted_count, 1);
    request.cursor = first.next_cursor;
    let last = project("head", &board, &request).unwrap();
    assert_eq!(last.data.offset, 1);
    assert_ne!(first.data.rows[0].id, last.data.rows[0].id);
    assert!(!last.truncated);
    assert!(last.next_cursor.is_none());
    assert!(matches!(
        project("new", &board, &request),
        Err(Error::ResyncRequired)
    ));
    request.fixed_commit = Some("older".into());
    assert!(matches!(
        project("head", &board, &request),
        Err(Error::ResyncRequired)
    ));
    request.fixed_commit = None;
    request.view = View::Objective;
    request.id = Some("goal".into());
    assert!(matches!(
        project("head", &board, &request),
        Err(Error::ResyncRequired)
    ));
    request.cursor = None;
    request.limit = 33;
    assert!(matches!(
        project("head", &board, &request),
        Err(Error::InvalidTransition(_))
    ));
}

#[test]
fn focus_pages_all_edges_and_bounds_text_without_silent_omissions() {
    let mut board = board();
    for i in 0..21 {
        let id = format!("other-{i}");
        board
            .tickets
            .get_mut("b")
            .unwrap()
            .depends_on
            .insert(id.clone());
        board
            .tickets
            .insert(id.clone(), ticket(&id, TicketKind::Work, None));
    }
    board.tickets.get_mut("b").unwrap().contract.title = "深".repeat(300);
    let mut request = WorldRequest {
        view: View::Focus,
        id: Some("b".into()),
        ..Default::default()
    };
    let first = project("head", &board, &request).unwrap();
    let row = &first.data.rows[0];
    assert!(row.preview_truncated);
    assert!(row.title.len() <= 256);
    assert_eq!(row.omitted_dependencies, 6);
    assert_eq!(first.data.total, 23);
    assert!(first.truncated);
    request.cursor = first.next_cursor;
    let last = project("head", &board, &request).unwrap();
    assert!(!last.truncated);
    assert_eq!(last.data.rows.len() + first.data.rows.len(), 23);
}

#[test]
fn incomplete_graph_cannot_look_like_empty_coverage() {
    let mut board = board();
    let dependency = board.tickets.remove("a").unwrap();
    assert!(matches!(
        project("head", &board, &WorldRequest::default()),
        Err(Error::ResyncRequired)
    ));
    board.tickets.insert(dependency.id.clone(), dependency);
    board.tickets.remove("part");
    assert!(matches!(
        project("head", &board, &WorldRequest::default()),
        Err(Error::ResyncRequired)
    ));
}

#[test]
fn current_requests_roll_up_nested_goals_even_when_the_child_is_off_page() {
    let mut board = board();
    for (id, generation, contract, status, kind) in [
        ("active", 0, 1, "open", json!({"kind":"question"})),
        ("old-contract", 0, 2, "open", json!({"kind":"question"})),
        ("old-attempt", 1, 1, "open", json!({"kind":"question"})),
        ("answered", 0, 1, "answered", json!({"kind":"question"})),
        (
            "approval",
            0,
            1,
            "open",
            json!({"kind":"approval","fingerprint":"abc",
            "action":{"kind":"test","target":"private","data_hash":"hash","permissions":[],"risk":"low"}}),
        ),
    ] {
        board.requests.insert(id.into(), serde_json::from_value(json!({
            "id":id, "work_id":"b", "generation":generation, "contract_revision":contract,
            "prompt_revision":1,"kind":kind,"prompt":"private input","status":status,"updated_seq":1
        })).unwrap());
    }
    let global = project("head", &board, &WorldRequest::default()).unwrap();
    assert_eq!(global.data.rows[0].open_questions, 0);
    assert_eq!(global.data.rows[1].open_questions, 1);
    assert_eq!(global.data.rows[1].open_approvals, 1);
    assert!(!serde_json::to_string(&global).unwrap().contains("private"));
    let nested = project(
        "head",
        &board,
        &WorldRequest {
            view: View::Objective,
            id: Some("part".into()),
            limit: 1,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(nested.truncated);
    assert_eq!(nested.data.rows[0].open_questions, 1);
    assert_eq!(nested.data.rows[0].open_approvals, 1);
}

#[test]
fn opportunities_are_stable_across_bookkeeping_and_roll_up_only_eligible_work() {
    use bamboo_orchestration::discovery::{discover, Kind};
    use bamboo_tickets::WorkState;
    let mut board = board();
    assert!(discover(&board).is_empty());
    for work in ["a", "b"] {
        board.tickets.get_mut(work).unwrap().state = WorkState::Ready;
    }
    let first = discover(&board);
    assert_eq!(first["a"].kind, Kind::Unowned);
    assert!(!first.contains_key("b"));
    board.seq += 1;
    assert_eq!(first["a"].id, discover(&board)["a"].id);
    let mut another = board.tickets["b"].clone();
    another.id = "c".into();
    board.tickets.insert("c".into(), another);
    let shared = discover(&board);
    assert_eq!(shared["a"].kind, Kind::SharedBlocker);
    assert_eq!(shared["a"].affected, 2);
    assert_ne!(first["a"].id, shared["a"].id);
    assert!(shared["a"].suggestion_only);
    board.tickets.get_mut("a").unwrap().paused = true;
    assert!(discover(&board).is_empty());
    board.tickets.get_mut("b").unwrap().depends_on.clear();
    let global = project("head", &board, &WorldRequest::default()).unwrap();
    let child = global.data.rows[1].opportunity.as_ref().unwrap();
    assert_eq!(child.work_id, "b");
    let b = board.tickets.get_mut("b").unwrap();
    b.active_assignment = Some("existing".into());
    assert!(discover(&board).is_empty());
    let b = board.tickets.get_mut("b").unwrap();
    b.active_assignment = None;
    b.state = WorkState::Blocked;
    b.current_submission = Some("obsolete".into());
    assert_eq!(discover(&board)["b"].kind, Kind::Reverify);
    board.tickets.get_mut("b").unwrap().archived = true;
    assert!(discover(&board).is_empty());
}

#[test]
fn discovery_respects_the_entire_objective_and_authority_epoch() {
    use bamboo_orchestration::discovery::discover;
    use bamboo_tickets::WorkState;
    let mut board = board();
    let work = board.tickets.get_mut("b").unwrap();
    work.state = WorkState::Ready;
    work.depends_on.clear();
    let original = discover(&board)["b"].id.clone();
    board.authority_epoch += 1;
    assert_ne!(discover(&board)["b"].id, original);
    for status in ["cancel", "pause", "archive", "cycle"] {
        let mut hidden = board.clone();
        let goal = hidden.tickets.get_mut("goal").unwrap();
        match status {
            "cancel" => goal.state = WorkState::Cancelled,
            "pause" => goal.paused = true,
            "archive" => goal.archived = true,
            _ => goal.parent = Some("part".into()),
        }
        assert!(discover(&hidden).is_empty());
    }
}
