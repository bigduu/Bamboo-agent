use super::*;
use model::Decision;
use policy::{Outcome, Update};

mod host;

fn fixture() -> (ProjectManifest, Portfolio, CancellationToken) {
    let now = Utc::now();
    let project = ProjectManifest::new(ProjectId::new(), "Scope", None, now);
    let mut book = Portfolio::default();
    book.insert_goal(
        &project,
        Objective {
            objective: "Release".into(),
            acceptance: "Accepted deliverable".into(),
            ticket_ids: vec![],
        },
        now,
    )
    .unwrap();
    let host = CancellationToken::new();
    book.projects.get_mut(&project.id).unwrap().arm(
        Identity {
            scope: scope(&project),
            manager: "manager".into(),
            conversation: SessionConversationFence::capture(&Session::new("manager", "local"))
                .unwrap(),
            supervisor: bamboo_domain::SupervisorReference {
                session_id: bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID.into(),
                incarnation_id: Uuid::new_v4(),
            },
        },
        &host,
        now,
    );
    (project, book, host)
}

fn decision(action: &str) -> Value {
    json!({"action":action, "progress":"Waiting on the build", "steps":[{"text":"Run tests","status":"doing"}],
        "next_minutes":37,"next_reason":"Review the next test run"})
}

fn update(action: &str, marker: &str) -> Outcome {
    Outcome::updated(Update {
        decision: Decision::parse(&decision(action).to_string()).unwrap(),
        marker: marker.into(),
        attention: None,
        pending: true,
    })
}

#[test]
fn private_model_response_cannot_encode_a_tool_or_a_hidden_target() {
    for (key, value) in [
        ("next_minutes", json!(4)),
        ("next_minutes", json!(361)),
        ("work_id", json!("other")),
        ("next_reason", json!(" ")),
        ("call", json!("work_dispatch")),
        ("steps", json!([{"text":"bad","status":"authorized"}])),
        (
            "steps",
            json!([{"text":"bad","status":"done","work_id":"elsewhere"}]),
        ),
    ] {
        let mut bad = decision("wait");
        bad[key] = value;
        assert!(Decision::parse(&bad.to_string()).is_err(), "{bad}");
    }
    for action in [
        "accept", "approve", "stop", "transfer", "advance", "blocked",
    ] {
        assert!(Decision::parse(&decision(action).to_string()).is_err());
    }
    let mut good = decision("advance");
    good["work_id"] = json!("ready");
    good["record_revision"] = json!(4);
    assert!(Decision::parse(&good.to_string()).is_ok());
}

#[test]
fn owner_commands_reject_implicit_authority_and_unknown_fields() {
    let mut start = json!({"expected_revision":"revision","action":"start","objective":"One","acceptance":"Two","language":"en"});
    assert!(serde_json::from_value::<Edit>(start.clone()).is_ok());
    start["approved"] = json!(true);
    assert!(serde_json::from_value::<Edit>(start).is_err());
    for bad in [
        json!({"expected_revision":"old","action":"resume_activity","mode":"manage"}),
        json!({"expected_revision":"old","action":"pause_activity","project_id":"foreign"}),
        json!({"action":"stop","id":Uuid::new_v4()}),
        json!({"expected_revision":"old","action":"resume","id":Uuid::new_v4(),"ticket_ids":[]}),
    ] {
        assert!(serde_json::from_value::<Edit>(bad).is_err());
    }
    for wrong in [
        vec!["x".into(), "x".into()],
        vec![" x".into()],
        vec!["x\r".into()],
        vec!["界".repeat(90)],
    ] {
        assert!(Objective {
            objective: "Task".into(),
            acceptance: "Done".into(),
            ticket_ids: wrong
        }
        .validate()
        .is_err());
    }
}

#[test]
fn progress_is_deduplicated_and_stalled_execution_escalates() {
    let (project, mut book, _host) = fixture();
    let id = &project.id;
    let now = Utc::now();
    book.finish(id, update("progress", "a"), now);
    assert_eq!(
        book.projects[id].goal.next_check_at,
        Some(now + Duration::minutes(37))
    );
    assert_eq!(book.projects[id].goal.steps.len(), 1);
    book.finish(id, update("progress", "a"), now + Duration::minutes(37));
    assert_eq!(book.reports.len(), 1);
    book.finish(id, update("progress", "b"), now + Duration::minutes(74));
    assert_eq!(book.reports.len(), 2);
    book.finish(id, update("wait", "b"), now + Duration::minutes(150));
    assert!(book.projects[id].running());
    book.finish(id, update("wait", "b"), now + Duration::minutes(195));
    assert!(book.projects[id].running());
    assert_eq!(book.projects[id].goal.reason, Some(Reason::Changes));
    assert!(book.projects[id].goal.next_check_at.is_none());
    assert_eq!(book.reports[0].1.kind, Kind::Blocked);
}

#[test]
fn pending_owner_decisions_keep_only_an_event_watch_until_the_submission_changes() {
    for action in ["blocked", "wait", "progress"] {
        let (project, mut book, host) = fixture();
        let id = &project.id;
        let now = Utc::now();
        let mut reply = decision(action);
        if action == "blocked" {
            reply["blocker"] = json!("Please check this submission");
        }
        for marker in ["submission", "unrelated-progress"] {
            book.finish(
                id,
                Outcome::updated(Update {
                    decision: Decision::parse(&reply.to_string()).unwrap(),
                    marker: marker.into(),
                    attention: Some("await-acceptance".into()),
                    pending: false,
                }),
                now,
            );
            assert!(book.projects[id].running());
            assert_eq!(book.projects[id].goal.reason, Some(Reason::Changes));
            assert!(book.projects[id].goal.next_check_at.is_none());
        }
        assert_eq!(book.reports.len(), 1);
        book.finish(id, update("progress", "accepted"), now + MIN_INTERVAL);
        assert!(book.projects[id].goal.blocker.is_none());
        assert!(book.projects[id].goal.next_check_at.is_some());
        assert_eq!(book.reports[0].1.kind, Kind::Progress);
        host.cancel();
        assert!(!book.projects[id].running());
    }
}

#[test]
fn an_independent_dispatch_reports_the_pending_decision_once() {
    let (project, mut book, _host) = fixture();
    let id = &project.id;
    for work in ["one", "two"] {
        let mut reply = decision("advance");
        reply["work_id"] = json!(work);
        reply["record_revision"] = json!(1);
        book.finish(
            id,
            Outcome::updated(Update {
                decision: Decision::parse(&reply.to_string()).unwrap(),
                marker: work.to_string(),
                attention: Some("unchanged pending decision".to_string()),
                pending: true,
            }),
            Utc::now(),
        );
        assert!(book.projects[id].running());
        assert!(book.projects[id].goal.blocker.is_some());
    }
    assert_eq!(
        book.reports
            .iter()
            .filter(|(_, r)| r.kind == Kind::Blocked)
            .count(),
        1
    );
    assert_eq!(
        book.reports
            .iter()
            .filter(|(_, r)| r.kind == Kind::Dispatched)
            .count(),
        2
    );
}

#[test]
fn even_a_verified_completion_requires_owner_confirmation() {
    let (project, mut book, _host) = fixture();
    book.finish(&project.id, update("complete", "proof"), Utc::now());
    let entry = &book.projects[&project.id];
    assert_eq!(entry.goal.status, Status::Review);
    assert!(!entry.running());
    assert_eq!(book.reports[0].1.kind, Kind::Review);
}

#[test]
fn reservations_survive_rearm_and_provider_errors_stop_retrying() {
    let (project, mut book, _host) = fixture();
    let now = Utc::now();
    let id = &project.id;
    for i in 0..24 {
        assert!(book.reserve(id, now + MIN_INTERVAL * i));
        assert!(!book.reserve(id, now + MIN_INTERVAL * i));
    }
    assert!(!book.reserve(id, now + Duration::hours(23)));
    assert_eq!(book.projects[id].goal.reason, Some(Reason::Budget));
    assert_eq!(
        book.projects[id].goal.next_check_at,
        Some(now + Duration::days(1))
    );
    assert!(book.reserve(id, now + Duration::days(1)));
    for i in 0..3 {
        book.finish(
            id,
            Outcome::Deferred(Reason::Model),
            now + Duration::hours(i),
        );
    }
    assert_eq!(book.projects[id].goal.status, Status::Failed);
    assert!(!book.projects[id].running());
}

#[tokio::test]
async fn a_second_host_cannot_claim_or_replay_a_live_reservation() {
    let home = tempfile::tempdir().unwrap();
    let (project, mut book, token) = fixture();
    let service = Service::new(home.path());
    service.host.set(token.clone()).unwrap();
    assert!(book.reserve(&project.id, Utc::now()));
    let guard = service.access().await.unwrap();
    service.commit(guard, book, true).await.unwrap();
    let other = Service::new(home.path());
    assert!(other.access().await.is_err());
    token.cancel();
    drop(service);
    let guard = other.access().await.unwrap();
    let reloaded = &guard.as_ref().unwrap().book;
    assert_eq!(reloaded.attempts.len(), 1);
    assert!(matches!(
        reloaded.projects[&project.id].goal.last_check_result,
        Some(CheckResult::Interrupted)
    ));
    assert!(!reloaded.projects[&project.id].running());
    let base = ProjectActivity {
        paused: false,
        needs_resume: false,
        scan_enabled: false,
    };
    let activity = reloaded.activity(&project, base, Utc::now());
    assert!(activity.paused && activity.needs_resume);
    assert!(reloaded
        .entry(&project)
        .unwrap()
        .snapshot(Utc::now())
        .next_check_at
        .is_none());
}

#[test]
fn recovery_only_observes_and_cannot_extend_either_deadline() {
    let (project, mut book, _token) = fixture();
    let entry = book.projects.get_mut(&project.id).unwrap();
    let now = Utc::now();
    assert!(!entry.can_recover(now));
    entry.goal.mode = Mode::Manage;
    entry.monitor_only = true;
    let end = now + Duration::minutes(2);
    entry.resume_until = Some(end);
    assert!(entry.can_recover(now));
    assert_eq!(entry.check_mode(), Mode::Observe);
    assert_eq!(entry.check_deadline(), Some(end));
    assert!(!entry.can_recover(end));
    entry.goal.expires_at = Some(now);
    assert!(!entry.can_recover(now));
    assert_eq!(entry.check_deadline(), Some(now));
    assert!(!entry.running());
}

#[test]
fn plan_dependencies_only_reference_distinct_earlier_items() {
    let mut reply = decision("plan");
    let item = json!({"title":"First","objective":"Produce evidence","acceptance":"Evidence verified","depends_on":[]});
    reply["proposed_plan"] = json!([item, item]);
    reply["proposed_plan"][1]["title"] = json!("Next");
    for invalid in [
        json!([0]),
        json!([2]),
        json!([1, 1]),
        json!(["other-project"]),
    ] {
        reply["proposed_plan"][1]["depends_on"] = invalid;
        assert!(Decision::parse(&reply.to_string()).is_err());
    }
    reply["proposed_plan"][1]["depends_on"] = json!([1]);
    Decision::parse(&reply.to_string()).unwrap();
    reply["proposed_plan"][0]["depends_on"] = json!([2]);
    assert!(Decision::parse(&reply.to_string()).is_err());
    reply["proposed_plan"][0]["depends_on"] = json!([]);
    reply["action"] = json!("wait");
    assert!(Decision::parse(&reply.to_string()).is_err());
}
