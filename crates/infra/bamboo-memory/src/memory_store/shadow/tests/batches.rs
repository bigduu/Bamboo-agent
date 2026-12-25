use super::*;
use bamboo_domain::{FunctionCall, ToolCall};

fn batch(ids: &[&str]) -> Vec<Message> {
    let calls = ids
        .iter()
        .map(|id| ToolCall {
            id: (*id).into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "exec_command".into(),
                arguments: json!({"cmd":"go test -json -count=1 ."}).to_string(),
            },
        })
        .collect();
    let mut rows = vec![Message::assistant("", Some(calls))];
    for &id in ids {
        let success = id != "red";
        let mut result = Message::tool_result_with_status(id, "opaque", success);
        result.metadata = Some(json!({
            "tool_name":"exec_command", "elapsed_ms":12,
            "is_mutating":true, "auto_approved":false, "success":success
        }));
        rows.push(result);
    }
    rows
}

fn with_batches() -> Session {
    let mut session = corrected();
    session
        .messages
        .splice(3..3, batch(&["red"]).into_iter().chain(batch(&["green"])));
    session.messages.splice(1..1, batch(&["one", "two"]));
    session
}

#[test]
fn saved_parallel_and_repeated_batches_preserve_adjacency_and_counts() {
    let mut s = with_batches();
    let mut prefix = Session::new("chat", "model");
    turn(&mut prefix, "ask", "fixed");
    prefix.messages.splice(1..1, batch(&["before"]));
    s.messages.splice(0..0, prefix.messages);
    turn(&mut s, "ask", "regressed");
    let index = s.messages.len() - 1;
    s.messages.splice(index..index, batch(&["after"]));
    let saved: Session = serde_json::from_slice(&serde_json::to_vec(&s).unwrap()).unwrap();
    let snapshot = exchanges(&saved).unwrap();
    let spans: Vec<_> = snapshot.turns.iter().map(|t| (t.start, t.end)).collect();
    assert_eq!(spans, [(0, 4), (4, 9), (9, 15), (15, 19)]);
    for turn in snapshot.turns {
        assert_eq!(turn.request, &saved.messages[turn.start]);
        assert_eq!(turn.reply, &saved.messages[turn.end - 1]);
        assert_eq!(turn.steps, &saved.messages[turn.start + 1..turn.end - 1]);
    }
    let result = report(&saved).unwrap();
    assert_eq!(result.candidate, "original");
    assert_eq!(result.revision, snapshot.revision);
    assert_eq!(
        result.before,
        Counts {
            evaluated: 1,
            errors: 1,
            ..Counts::default()
        }
    );
    assert_eq!(
        result.after,
        Counts {
            evaluated: 1,
            shadow_errors: 1,
            regressions: 1,
            ..Counts::default()
        }
    );
}

#[test]
fn tool_payload_changes_revision_but_cannot_become_evidence() {
    let base = with_batches();
    let revision = report(&base).unwrap().revision;
    for edit in [
        (|row: &mut [Message]| row[2].content = "fix".into()) as fn(&mut [Message]),
        |row| row[7].content = "PASS".into(),
        |row| row[9].content = "FAIL".into(),
        |row| row[1].tool_calls.as_mut().unwrap()[0].function.arguments = "{}".into(),
    ] {
        let mut session = base.clone();
        edit(&mut session.messages);
        let result = report(&session).unwrap();
        assert_ne!(result.revision, revision);
        assert_eq!(result.candidate, "original");
        assert_eq!(result.before, Counts::default());
        assert_eq!(result.after, Counts::default());
    }
}

#[test]
fn incomplete_spoofed_and_ambiguous_batches_are_ineligible() {
    for (i, edit) in [
        (|rows: &mut Vec<Message>| {
            rows.remove(2);
        }) as fn(&mut Vec<Message>),
        |rows| {
            rows.remove(9);
        },
        |rows| rows.swap(2, 3),
        |rows| rows.swap(7, 9),
        |rows| rows[2].tool_call_id = Some("foreign".into()),
        |rows| rows[2].tool_call_id = Some("two".into()),
        |rows| rows[1].tool_calls.as_mut().unwrap().clear(),
        |rows| rows[1].tool_calls.as_mut().unwrap()[0].function.arguments = "{".into(),
        |rows| rows[1].tool_calls.as_mut().unwrap()[0].tool_type = "user".into(),
        |rows| rows[1].role = Role::Tool,
        |rows| rows[2].role = Role::Assistant,
        |rows| rows[1].phase = Some(MessagePhase::FinalAnswer),
        |rows| rows[2].phase = Some(MessagePhase::Commentary),
        |rows| rows[1].metadata = Some(json!({"runtime_kind":"synthetic"})),
        |rows| rows[2].metadata = None,
        |rows| rows[2].metadata.as_mut().unwrap()["hidden_from_ui"] = true.into(),
        |rows| rows[2].metadata.as_mut().unwrap()["tool_name"] = "other".into(),
        |rows| rows[2].metadata.as_mut().unwrap()["success"] = false.into(),
        |rows| rows[2].tool_success = None,
        |rows| rows[1].compressed = true,
        |rows| rows[2].compression_level = 1,
        |rows| rows[2].compressed_by_event_id = Some("summary".into()),
        |rows| rows.insert(8, Message::system("pause")),
        |rows| rows.insert(8, Message::user("interruption")),
        |rows| rows.insert(8, Message::assistant("partial", None)),
        |rows| rows[0].content = "edited human input".into(),
        |rows| rows[10].metadata = None,
        |rows| rows.push(Message::tool_result("one", "orphan")),
    ]
    .into_iter()
    .enumerate()
    {
        let mut session = with_batches();
        edit(&mut session.messages);
        assert!(
            analyze(&session, |_, _, _, _| Some(()), |_, _| panic!()).is_none(),
            "edit {i}"
        );
    }
}

#[test]
fn duplicate_or_invalid_ids_never_bind_even_with_matching_receipts() {
    for id in ["", " ", " bad", "one", "red", "green"] {
        let mut session = with_batches();
        session.messages[1].tool_calls.as_mut().unwrap()[1].id = id.into();
        session.messages[3].tool_call_id = Some(id.into());
        assert!(report(&session).is_none(), "{id}");
    }
}

#[test]
fn long_history_binds_the_entire_prefix_and_keeps_original_coordinates() {
    let mut session = with_batches();
    let offset = MAX_MESSAGES - session.messages.len();
    session.messages.splice(
        0..0,
        (0..offset).map(|_| {
            let mut row = Message::system("archive");
            row.compressed = true;
            row
        }),
    );
    // A bounded prefix over 4 MiB still participates in the revision.
    for row in &mut session.messages[..65] {
        row.content = "x".repeat(MAX_TEXT_BYTES);
    }
    let result = report(&session).unwrap();
    assert_eq!(result.correction_start, offset);
    assert_eq!(result.before, Counts::default());
    assert_eq!(result.after, Counts::default());

    let revision = result.revision;
    session.messages[0].content.pop();
    assert_ne!(report(&session).unwrap().revision, revision);
    session.messages[0] = Message::tool_result("two", "ambiguous");
    session.messages[0].compressed = true;
    assert!(report(&session).is_none());
}

#[test]
fn compressed_intervening_turn_leaves_an_unbridgeable_gap() {
    let mut session = corrected();
    let mut intervening = corrected();
    intervening.messages.truncate(2);
    intervening.messages[1].compressed = true;
    session.messages.splice(2..2, intervening.messages);
    let snapshot = exchanges(&session).unwrap();
    assert_eq!(snapshot.turns.len(), 2);
    assert_eq!(snapshot.turns[0].end, 2);
    assert_eq!(snapshot.turns[1].start, 4);
    assert!(report(&session).is_none());
}
