use super::*;
use book::{Reason, Status};
use chrono::{DateTime, Duration};
use model::{Action, Decision};
use policy::Due;
use timing::Settings;

mod host;

fn at(raw: &str) -> DateTime<Utc> {
    raw.parse().unwrap()
}

fn now() -> DateTime<Utc> {
    at("2026-04-01T01:00:00Z")
}

fn owner() -> Owner {
    Owner {
        supervisor: SupervisorReference {
            session_id: DEFAULT_SUPERVISOR_SESSION_ID.into(),
            incarnation_id: Uuid::new_v4(),
        },
        conversation: SessionConversationFence::capture(&Session::new(
            DEFAULT_SUPERVISOR_SESSION_ID,
            "model",
        ))
        .unwrap(),
    }
}

fn edit(book: &mut Book, mut raw: Value, at: DateTime<Utc>) -> Result<(), Error> {
    raw["expected_revision"] = json!(book.revision);
    book.apply(serde_json::from_value(raw).unwrap(), at)
        .map(|_| ())
}

fn start(source: Value) -> Book {
    start_at(source, now())
}

fn start_at(source: Value, at: DateTime<Utc>) -> Book {
    let mut book = Book::empty(owner());
    edit(
        &mut book,
        json!({"action":"start","goal":"Wait for acceptance","source":source}),
        at,
    )
    .unwrap();
    book
}

fn decision(action: Action, text: &str) -> Decision {
    Decision {
        action,
        text: text.into(),
        next_minutes: 42,
    }
}

#[test]
fn local_slots_are_future_only_and_respect_overnight_quiet_time() {
    let mut s = Settings::local(Some("Asia/Shanghai".into()), Some("zh-CN".into()));
    s.morning = Some("09:00".into());
    s.evening = Some("18:30".into());
    s.quiet_from = Some("22:30".into());
    s.quiet_until = Some("07:30".into());
    s.validate().unwrap();
    let slot = s.next_brief(now()).unwrap();
    assert_eq!(slot.kind, ReportKind::Evening);
    assert_eq!(slot.at, at("2026-04-01T10:30:00Z"));
    assert_eq!(s.next_brief(slot.at).unwrap().at, now() + Duration::days(1));
    assert_eq!(
        s.quiet_end(at("2026-04-01T14:30:00Z")),
        Some(at("2026-04-01T23:30:00Z"))
    );
    assert_eq!(s.quiet_end(at("2026-04-01T23:30:00Z")), None);
    for time in ["22:30", "00:10", "18:30", "25:00", "7:31", "07:75", ""] {
        s.morning = Some(time.into());
        assert!(s.validate().is_err(), "{time}");
    }
    s.morning = None;
    s.quiet_until = None;
    assert!(s.validate().is_err());
    s.quiet_from = None;
    s.timezone = "Pacific/Bogus".into();
    assert!(s.validate().is_err());
}

#[test]
fn daylight_saving_gaps_skip_only_one_brief_and_folds_do_not_repeat_it() {
    let mut s = Settings::local(Some("America/New_York".into()), None);
    s.morning = Some("02:30".into());
    let before = at("2026-03-07T08:00:00Z");
    assert_eq!(s.next_brief(before).unwrap().at, at("2026-03-09T06:30:00Z"));
    s.morning = Some("01:30".into());
    let first = s.next_brief(at("2026-11-01T04:30:00Z")).unwrap().at;
    assert_eq!(first, at("2026-11-01T05:30:00Z"));
    assert_eq!(s.next_brief(first).unwrap().at, at("2026-11-02T06:30:00Z"));
    s.quiet_from = Some("22:00".into());
    s.quiet_until = Some("02:30".into());
    assert_eq!(
        s.quiet_end(at("2026-03-08T06:55:00Z")),
        Some(at("2026-03-08T07:00:00Z"))
    );
    s.quiet_until = Some("01:30".into());
    assert_eq!(
        s.quiet_end(at("2026-11-01T06:15:00Z")),
        Some(at("2026-11-01T06:30:00Z"))
    );
}

#[test]
fn checks_deadline_transitions_and_limits_multibyte_inbox_payloads() {
    let agenda = json!({"items":[{"due_at":now()+Duration::minutes(100)}]});
    assert_eq!(evidence::next_check(&agenda, now(), 120), 41);
    assert_eq!(evidence::next_check(&agenda, now(), 10), 10);
    let signals = vec!["项".repeat(2000); 4];
    let facts = runtime::inbox_facts(&signals);
    assert_eq!(facts["omitted_count"], 2);
    assert_eq!(facts["owner_updates_newest_first"][0], signals[0]);
    assert!(facts.to_string().len() < 13 * 1024);
}

#[test]
fn brief_waits_behind_active_chat_but_never_replays_an_expired_slot() {
    let mut book = Book::empty(owner());
    edit(
        &mut book,
        json!({"action":"configure","settings":{
            "timezone":"UTC","language":"en","morning":"01:01"
        }}),
        now(),
    )
    .unwrap();
    let slot = book.next_brief.unwrap();
    book.brief_retry_at = Some(slot.at + Duration::minutes(1));
    assert_eq!(book.due(slot.at, &Default::default()), None);
    assert_eq!(
        book.due(slot.at + Duration::minutes(1), &Default::default()),
        Some(Due::Brief(slot))
    );
    assert!(book.skip_missed_brief(slot.at + Duration::minutes(21)));
    assert!(book.brief_retry_at.is_none());
    assert_eq!(book.next_brief.unwrap().at, slot.at + Duration::days(1));
}

#[test]
fn a_cancelled_brief_yields_to_new_signals_until_its_retry_floor() {
    let mut book = start(json!({"kind":"inbox"}));
    let id = book.watches[0].id;
    edit(
        &mut book,
        json!({"action":"configure","settings":{
            "timezone":"UTC","language":"en","morning":"01:01"
        }}),
        now(),
    )
    .unwrap();
    let slot = book.next_brief.unwrap();
    book.reserve(Due::Brief(slot), slot.at).unwrap();
    for second in 1..60 {
        let at = slot.at + Duration::seconds(second);
        edit(
            &mut book,
            json!({"action":"signal","id":id,
            "event_id":second.to_string(),"text":"Updated"}),
            at,
        )
        .unwrap();
        assert_eq!(book.due(at, &Default::default()), Some(Due::Watch(id)));
    }
    assert_eq!(book.attempts.len(), 1);
    assert_eq!(
        book.due(slot.at + Duration::minutes(1), &Default::default()),
        Some(Due::Brief(slot))
    );
}

#[test]
fn reopening_clears_live_admission_and_skips_missed_slots_even_after_hard_exit() {
    let mut book = start(json!({"kind":"agenda"}));
    edit(
        &mut book,
        json!({"action":"configure","settings":{
            "timezone":"UTC","language":"en","morning":"08:00","evening":"17:00"
        }}),
        now(),
    )
    .unwrap();
    let before = book.revision;
    let next_day = now() + Duration::hours(33);
    book.reopen(next_day);
    assert!(book.paused);
    assert!(!book.running());
    assert!(book.snapshot()["next_brief_at"].is_null());
    assert!(book.snapshot()["watches"][0]["next_check_at"].is_null());
    assert_ne!(before, book.revision);
    assert_eq!(book.due(next_day, &Default::default()), None);
    edit(&mut book, json!({"action":"resume_all"}), next_day).unwrap();
    assert_eq!(book.next_brief.unwrap().at, at("2026-04-02T17:00:00Z"));
    let after = next_day + Duration::days(1);
    assert!(book.skip_missed_brief(after));
    assert_eq!(book.next_brief.unwrap().at, at("2026-04-03T17:00:00Z"));
}

#[test]
fn explicit_confirmation_is_individual_and_does_not_resurrect_paused_goals() {
    let mut book = Book::empty(owner());
    let proposal = book
        .propose("Check acceptance".into(), Source::Inbox, "key".into())
        .unwrap();
    let id = proposal["id"].clone();
    assert_eq!(book.status()["proposed"], 1);
    assert!(!book.running());
    edit(&mut book, json!({"action":"pause_all"}), now()).unwrap();
    edit(&mut book, json!({"action":"resume_all"}), now()).unwrap();
    assert!(!book.running());
    edit(&mut book, json!({"action":"resume","id":id}), now()).unwrap();
    assert!(book.running());
    assert_eq!(book.watches[0].expires_at, Some(now() + Duration::days(7)));
    edit(&mut book, json!({"action":"pause","id":id}), now()).unwrap();
    edit(&mut book, json!({"action":"pause_all"}), now()).unwrap();
    edit(&mut book, json!({"action":"resume_all"}), now()).unwrap();
    assert!(!book.running());
    assert_eq!(book.watches[0].status, Status::Paused);
    edit(&mut book, json!({"action":"remove","id":id}), now()).unwrap();
    assert!(book
        .propose("Check acceptance".into(), Source::Inbox, "key".into())
        .is_err());
    assert!(book.watches.is_empty());
}

#[test]
fn crossing_the_expiry_boundary_requires_a_fresh_owner_decision() {
    let mut book = start(json!({"kind":"agenda"}));
    let id = book.watches[0].id;
    edit(&mut book, json!({"action":"pause","id":id}), now()).unwrap();
    let later = now() + Duration::days(8);
    assert!(matches!(
        edit(&mut book, json!({"action":"resume","id":id}), later),
        Err(Error::Conflict)
    ));
    assert_eq!(book.watches[0].status, Status::Expired);
    assert!(!book.running());
    edit(&mut book, json!({"action":"resume","id":id}), later).unwrap();
    assert_eq!(book.watches[0].expires_at, Some(later + Duration::days(7)));
}

#[test]
fn owner_signals_are_deduplicated_and_their_raw_text_is_process_local() {
    let mut book = start(json!({"kind":"inbox"}));
    let id = book.watches[0].id;
    assert_eq!(book.due(now(), &Default::default()), None);
    let signal =
        json!({"action":"signal","id":id,"event_id":"private-event","text":"private milestone"});
    edit(&mut book, signal.clone(), now()).unwrap();
    edit(&mut book, signal.clone(), now()).unwrap();
    assert_eq!(book.watches[0].signals.len(), 1);
    assert_eq!(book.due(now(), &Default::default()), Some(Due::Watch(id)));
    let file = serde_json::to_string(&book).unwrap();
    assert!(!file.contains("private"));
    assert!(!book.snapshot().to_string().contains("private"));
    let mut reopened: Book = serde_json::from_str(&file).unwrap();
    reopened.reopen(now());
    assert!(edit(&mut reopened, signal, now()).is_err());
    edit(&mut reopened, json!({"action":"resume_all"}), now()).unwrap();
    assert_eq!(reopened.due(now(), &Default::default()), None);
    assert_eq!(reopened.watches[0].reason, Some(Reason::Waiting));
}

#[test]
fn rejects_cross_scope_commands_and_stale_controls() {
    for value in [
        json!({"kind":"agenda","ticket_id":"other"}),
        json!({"kind":"inbox","body":"unknown"}),
        json!({"kind":"mail","address":"x"}),
        json!({"kind":"ticket"}),
    ] {
        assert!(serde_json::from_value::<Source>(value).is_err());
    }
    let mut book = Book::empty(owner());
    assert!(serde_json::from_value::<Edit>(
        json!({"action":"pause_all","id":"hidden","expected_revision":book.revision})
    )
    .is_err());
    let stale = Edit {
        expected_revision: Uuid::new_v4(),
        command: Command::PauseAll {},
    };
    assert!(matches!(book.apply(stale, now()), Err(Error::Conflict)));
    assert!(!book.paused);
    assert!(book
        .propose("Password: hunter2".into(), Source::Inbox, "k".into())
        .is_err());
    assert!(book.propose(" ".into(), Source::Inbox, "x".into()).is_err());
    assert!(book.watches.is_empty());
}

#[test]
fn bounded_model_decisions_cannot_request_execution_or_extra_calls() {
    for bad in [
        r#"{"action":"send","text":"send","next_minutes":15}"#,
        r#"{"action":"complete","text":"","next_minutes":15}"#,
        r#"{"action":"wait","text":"interrupt","next_minutes":15}"#,
        r#"{"action":"wait","text":"","next_minutes":15,"tool":"approve"}"#,
        r#"{"action":"update","text":"Password: hunter2","next_minutes":15}"#,
        "model error",
    ] {
        assert!(Decision::parse(bad, false).is_err(), "{bad}");
    }
    let wait = r#"{"action":"wait","text":"","next_minutes":0}"#;
    assert_eq!(Decision::parse(wait, false).unwrap().next_minutes, 5);
    assert!(Decision::parse(wait, true).is_err());
    assert_eq!(
        Decision::parse(
            r#"{"action":"update","text":"Three due","next_minutes":9999}"#,
            true
        )
        .unwrap()
        .next_minutes,
        360
    );
}

#[test]
fn unchanged_checks_are_quiet_and_completion_is_terminal() {
    let mut book = start(json!({"kind":"agenda"}));
    let id = book.watches[0].id;
    let due = Due::Watch(id);
    book.accept(due, "one".into(), decision(Action::Wait, ""), now());
    assert_eq!(
        book.watches[0].next_check_at,
        Some(now() + Duration::minutes(42))
    );
    assert!(book.reports.is_empty());
    let dirty = std::collections::HashSet::from([id]);
    assert_eq!(book.due(now(), &dirty), None);
    assert_eq!(book.due(now() + Duration::minutes(2), &dirty), Some(due));
    book.accept(
        due,
        "two".into(),
        decision(Action::Blocked, "Need a decision"),
        now(),
    );
    book.accept(
        due,
        "two".into(),
        decision(Action::Update, "Still waiting"),
        now(),
    );
    book.accept(
        due,
        "three".into(),
        decision(Action::Blocked, "Need a decision"),
        now(),
    );
    assert_eq!(book.reports.len(), 1);
    let ack = book.reports[0].id;
    edit(&mut book, json!({"action":"ack","ids":[ack]}), now()).unwrap();
    assert_eq!(book.status()["unread"], 0);
    book.accept(
        due,
        "four".into(),
        decision(Action::Complete, "Verified"),
        now(),
    );
    assert_eq!(book.watches[0].status, Status::Completed);
    assert_eq!(book.status()["unread"], 1);
    assert!(!book.running());
    assert_eq!(book.due(now(), &dirty), None);
    assert!(edit(&mut book, json!({"action":"resume","id":id}), now()).is_err());
}

#[test]
fn history_keeps_the_last_goal_to_finish_or_expire_regardless_of_creation_order() {
    for expire in [false, true] {
        let mut book = start(json!({"kind":"agenda"}));
        let long = book.watches[0].id;
        let mut short = Vec::new();
        for ordinal in 1..=book::MAX_HISTORY {
            let at = now() + Duration::minutes(ordinal as i64);
            edit(
                &mut book,
                json!({
                    "action":"start", "source":{"kind":"agenda"},
                    "goal":format!("Item {ordinal}")
                }),
                at,
            )
            .unwrap();
            let id = book.watches[0].id;
            short.push(id);
            book.accept(
                Due::Watch(id),
                ordinal.to_string(),
                decision(Action::Complete, "Done"),
                at,
            );
        }
        if expire {
            let end = now() + Duration::days(7);
            assert!(book.expire(end));
            assert_eq!(book.watch_mut(long).unwrap().status, Status::Expired);
            edit(&mut book, json!({"action":"resume","id":long}), end).unwrap();
            assert_eq!(book.watch_mut(long).unwrap().status, Status::Active);
        } else {
            book.accept(
                Due::Watch(long),
                "final".into(),
                decision(Action::Complete, "Long review accepted"),
                now() + Duration::days(6),
            );
            assert_eq!(book.watch_mut(long).unwrap().status, Status::Completed);
            assert_eq!(book.reports[0].watch_id, Some(long));
            assert_eq!(book.reports[0].text, "Long review accepted");
            assert!(!book.reports[0].read);
        }
        assert_eq!(book.watches.len(), book::MAX_HISTORY);
        assert!(book.watch_mut(short[0]).is_err());
        assert!(book.reports.iter().all(|r| r.watch_id != Some(short[0])));
        assert!(book.watch_mut(*short.last().unwrap()).is_ok());
    }
}

#[test]
fn one_deadline_escalation_can_break_silence_without_new_source_data() {
    let mut book = start(json!({"kind":"agenda"}));
    let due = Due::Watch(book.watches[0].id);
    for (minutes, action, text) in [
        (0, Action::Update, "Review is pending"),
        (5, Action::Blocked, "Only one hour left to approve"),
        (30, Action::Blocked, "Still pending"),
        (60, Action::Update, "No news"),
    ] {
        book.accept(
            due,
            "same".into(),
            decision(action, text),
            now() + Duration::minutes(minutes),
        );
    }
    assert_eq!(book.reports.len(), 2);
    assert_eq!(book.reports[0].kind, ReportKind::Blocked);
}

#[test]
fn failures_back_off_and_rolling_budget_reserves_briefing_capacity() {
    let mut book = start(json!({"kind":"agenda"}));
    let id = book.watches[0].id;
    let due = Due::Watch(id);
    for count in 1..=3 {
        book.failed(due, Reason::Model, now());
        if count < 3 {
            let dirty = std::collections::HashSet::from([id]);
            assert_eq!(book.due(now() + Duration::minutes(2), &dirty), None);
            assert_eq!(
                book.due(now() + Duration::minutes(5 * count), &dirty),
                Some(due)
            );
            assert_eq!(
                book.watches[0].next_check_at,
                Some(now() + Duration::minutes(5 * count))
            );
        }
    }
    assert_eq!(book.watches[0].status, Status::Failed);
    assert!(!book.running());
    book.attempts = vec![now(); 46];
    assert_eq!(
        book.budget_until(due, now()),
        Some(now() + Duration::days(1))
    );
    let brief = Due::Brief(timing::Brief {
        at: now(),
        kind: ReportKind::Morning,
    });
    assert_eq!(book.budget_until(brief, now()), None);
    book.attempts.extend([now(); 2]);
    assert_eq!(
        book.budget_until(brief, now()),
        Some(now() + Duration::days(1))
    );
    assert_eq!(book.budget_until(due, now() + Duration::days(1)), None);
    assert!(book.expire(now() + Duration::days(7)));
    assert_eq!(book.watches[0].status, Status::Expired);
    assert!(!book.running());
}

#[tokio::test]
async fn a_failed_silent_write_stops_admission_and_interrupts_the_worker() {
    let home = tempfile::tempdir().unwrap();
    let store = Store::new(home.path());
    let mut book = start(json!({"kind":"agenda"}));
    let mut guard = store.access().await;
    store.load(&mut guard, book.owner.clone()).await.unwrap();
    store
        .commit(guard, book.clone(), CancellationToken::new(), false)
        .await
        .unwrap();
    let path = home.path().join("personal-followups.json");
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    let rx = store.changes.subscribe();
    book.propose("Something else".into(), Source::Agenda, "request".into())
        .unwrap();
    assert!(store
        .commit(
            store.access().await,
            book.clone(),
            CancellationToken::new(),
            false
        )
        .await
        .is_err());
    let guard = store.access().await;
    let actual = &guard.as_ref().unwrap().book;
    assert!(!actual.running());
    assert!(actual.paused);
    assert_ne!(actual.revision, book.revision);
    assert_eq!(*rx.borrow(), 1);
}

#[tokio::test]
async fn second_host_cannot_claim_the_same_watch_and_restart_cannot_run_it() {
    let home = tempfile::tempdir().unwrap();
    let first = Store::new(home.path());
    // Store::load reopens using the Host clock. Give it a live grant,
    // independently of the fixed dates used in the pure scheduling tests.
    let book = start_at(json!({"kind":"agenda"}), Utc::now());
    let owner = book.owner.clone();
    let mut guard = first.access().await;
    first.load(&mut guard, owner.clone()).await.unwrap();
    first
        .commit(guard, book, CancellationToken::new(), false)
        .await
        .unwrap();
    let next = Store::new(home.path());
    let mut guard = next.access().await;
    assert!(next.load(&mut guard, owner.clone()).await.is_err());
    drop(first);
    next.load(&mut guard, owner.clone()).await.unwrap();
    let saved = &guard.as_ref().unwrap().book;
    assert!(!saved.running());
    assert!(saved.paused);
    assert_eq!(saved.watches.len(), 1);
    assert_eq!(saved.watches[0].status, Status::Active);
    assert!(saved.snapshot()["watches"][0]["next_check_at"].is_null());
    let new_owner = Owner {
        supervisor: SupervisorReference {
            incarnation_id: Uuid::new_v4(),
            ..owner.supervisor
        },
        ..owner
    };
    next.load(&mut guard, new_owner).await.unwrap();
    assert!(guard.as_ref().unwrap().book.watches.is_empty());
}

#[test]
fn old_ticket_watch_does_not_disable_current_followups() {
    let mut raw = serde_json::to_value(start(json!({"kind":"agenda"}))).unwrap();
    let id = Uuid::new_v4();
    raw["watches"]
        .as_array_mut()
        .unwrap()
        .push(json!({"id":id,"source":{"kind":"ticket"}}));
    raw["proposal_keys"] = json!([["old", id]]);
    raw["reports"] = json!([{"id":Uuid::new_v4(),"watch_id":id,"kind":"update","text":"stale","created_at":now(),"read":false}]);
    let read = |v: &Value| persistence::decode(&serde_json::to_vec(v).unwrap());
    let kept = read(&raw).unwrap();
    assert_eq!(kept.watches.len(), 1);
    assert_eq!(kept.watches[0].source, Source::Agenda);
    assert!(kept.proposal_keys.is_empty() && kept.reports.is_empty());
    raw["watches"][1]["source"]["kind"] = json!("unknown");
    assert!(read(&raw).is_err());
}
