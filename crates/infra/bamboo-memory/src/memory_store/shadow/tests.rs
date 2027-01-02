use super::*;
use bamboo_domain::SessionKind;
use serde_json::json;

mod batches;

fn turn(session: &mut Session, text: &str, answer: &str) {
    let input = SessionMessageEnvelope::user_input(&session.id, text);
    session.add_message(input.to_provider_message().unwrap());
    let mut reply = Message::assistant(answer, None);
    reply.metadata =
        Some(json!({"turn_stats":{"completed_at":reply.created_at, "total_tokens":1}}));
    session.add_message(reply);
}

fn corrected() -> Session {
    let mut session = Session::new("chat", "model");
    session.set_project_id_meta("project");
    turn(&mut session, "ask", "original");
    turn(&mut session, "fix", "repaired");
    session
}

fn report(session: &Session) -> Option<Report<&str>> {
    analyze(
        session,
        |ask, original, fix, repaired| {
            (ask == "ask" && fix == "fix" && repaired == "repaired").then_some(original)
        },
        |request, reply| {
            assert_ne!(request, "fix");
            match reply {
                "bad" => Some((false, false)),
                "fixed" => Some((false, true)),
                "ok" => Some((true, true)),
                "regressed" => Some((true, false)),
                _ => None,
            }
        },
    )
}

#[test]
fn latest_correction_excludes_every_training_turn_and_separates_denominators() {
    let mut session = corrected();
    turn(&mut session, "ask", "fixed");
    turn(&mut session, "ask", "ok");
    turn(&mut session, "ask", "regressed");
    turn(&mut session, "other", "unrelated");
    turn(&mut session, "ask", "latest");
    turn(&mut session, "fix", "repaired");
    turn(&mut session, "ask", "bad");
    turn(&mut session, "ask", "fixed");
    let report = report(&session).unwrap();
    assert_eq!(report.candidate, "latest");
    assert_eq!(report.correction_start, 12);
    assert_eq!(
        serde_json::to_value(report.before).unwrap(),
        json!({"evaluated":3, "errors":1, "shadow_errors":1, "regressions":1, "abstained":1})
    );
    assert_eq!(
        report.after,
        Counts {
            evaluated: 2,
            errors: 2,
            shadow_errors: 1,
            ..Counts::default()
        }
    );
}

#[test]
fn direct_and_prompt_wrapped_inputs_work_without_inventing_holdouts() {
    let mut session = corrected();
    session.messages[0] = Message::user("ask");
    session.messages[2] = SessionMessageEnvelope::user_input(&session.id, "fix")
        .with_root_chat_prompt("prompt".into())
        .unwrap()
        .to_provider_message()
        .unwrap();
    let result = report(&session).unwrap();
    assert_eq!(result.before, Counts::default());
    assert_eq!(result.after, Counts::default());
    let mut input = SessionMessageEnvelope::user_input(&session.id, "different request")
        .with_root_chat_prompt("prompt".into())
        .unwrap();
    if let SessionMessageBody::RuntimeInstruction(body) = &mut input.body {
        body.provider_message.as_mut().unwrap().content.text = "fix".into();
    }
    session.messages[2] = input.to_provider_message().unwrap();
    assert!(report(&session).is_none());
}

#[test]
fn invalid_or_ambiguous_rows_never_join_turns_or_enter_replay() {
    for invalid in [
        Message::system("notice"),
        Message::tool_result("call", "output"),
        Message::assistant("partial", None),
        Message::user("extra"),
    ] {
        let mut session = corrected();
        session.messages.insert(2, invalid);
        assert!(report(&session).is_none());
    }
    let mut session = corrected();
    turn(&mut session, "ask", "ok");
    session.messages[5].compressed = true;
    turn(&mut session, "ask", "ok");
    session.messages[6].content_parts = Some(vec![]);
    turn(&mut session, "ask", "ok");
    session.messages[9].tool_call_id = Some("call".into());
    turn(&mut session, "ask", "ok");
    session.messages[11].metadata = None;
    assert_eq!(report(&session).unwrap().after, Counts::default());
}

#[test]
fn require_complete_final_and_exact_human_input() {
    let base = corrected();
    let mut session = base.clone();
    session.messages[1].phase = Some(bamboo_domain::MessagePhase::Commentary);
    assert!(report(&session).is_none());
    let mut session = base.clone();
    session.messages[3].metadata.as_mut().unwrap()["output_truncated"] = true.into();
    assert!(report(&session).is_none());
    let mut session = base.clone();
    session.messages[2].metadata = Some(json!({"runtime_kind":"retry_resume"}));
    assert!(report(&session).is_none());
    let mut session = base.clone();
    session.messages[0] = SessionMessageEnvelope::user_input("foreign", "ask")
        .to_provider_message()
        .unwrap();
    assert!(report(&session).is_none());
    let mut session = base.clone();
    session.messages[0].metadata.as_mut().unwrap()["session_message"]["body"]["text"] =
        "other".into();
    assert!(report(&session).is_none());
    let mut session = base;
    let mut input = SessionMessageEnvelope::user_input(&session.id, "ask");
    input.correlation_id = Some("session-guidance".into());
    session.messages[0] = input.to_provider_message().unwrap();
    assert!(report(&session).is_none());
}

#[test]
fn revision_binds_even_skipped_rows_and_session_lifetime() {
    let mut base = corrected();
    base.add_message(Message::system("private"));
    let digest = report(&base).unwrap().revision;
    assert_eq!(digest.len(), 64);
    assert_eq!(report(&base).unwrap().revision, digest);
    for change in [
        (|s: &mut Session| s.created_at += chrono::Duration::seconds(1)) as fn(&mut Session),
        |s| s.set_project_id_meta("another"),
        |s| s.messages[4].id.push('a'),
        |s| s.messages[4].content.push('a'),
        |s| s.messages[4].compressed = true,
        |s| s.messages[4].role = Role::User,
    ] {
        let mut edited = base.clone();
        change(&mut edited);
        assert_ne!(report(&edited).unwrap().revision, digest);
    }
}

#[test]
fn reject_untrusted_or_oversized_snapshots_in_full() {
    let mut full = corrected();
    full.messages
        .resize_with(MAX_MESSAGES, || Message::system("later"));
    assert!(report(&full).is_some());
    for change in [
        (|s: &mut Session| s.kind = SessionKind::Child) as fn(&mut Session),
        |s| s.parent_session_id = Some("parent".into()),
        |s| {
            s.metadata
                .insert("created_by_schedule_id".into(), "job".into());
        },
        |s| s.messages[3].id = s.messages[0].id.clone(),
        |s| s.add_message(Message::system("x".repeat(MAX_TEXT_BYTES + 1))),
        |s| s.messages[3].reasoning = Some("x".repeat(MAX_TRANSCRIPT_BYTES)),
        |s| {
            s.messages
                .resize_with(MAX_MESSAGES + 1, || Message::system("later"))
        },
    ] {
        let mut session = corrected();
        change(&mut session);
        assert!(analyze(&session, |_, _, _, _| Some(()), |_, _| panic!()).is_none());
    }
}

#[test]
fn one_complete_exchange_can_be_replayed_but_cannot_train() {
    let mut session = corrected();
    session.messages.truncate(2);
    let snapshot = exchanges(&session).unwrap();
    assert_eq!(snapshot.turns.len(), 1);
    let turn = &snapshot.turns[0];
    assert_eq!((turn.start, turn.end), (0, 2));
    assert!(analyze(
        &session,
        |_, _, _, _| -> Option<()> { panic!() },
        |_, _| panic!()
    )
    .is_none());
    session.messages[1].metadata = None;
    assert!(exchanges(&session).unwrap().turns.is_empty());
}
