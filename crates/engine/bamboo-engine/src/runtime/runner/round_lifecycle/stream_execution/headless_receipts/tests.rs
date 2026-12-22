use super::super::{project_tool_history, SESSION_RESPONSES_PREVIOUS_RESPONSE_ID_KEY};
use super::*;
use bamboo_agent_core::tools::{FunctionCall, FunctionSchema, ToolCall};
use serde_json::json;

fn call(id: &str, name: &str) -> ToolCall {
    ToolCall {
        id: id.into(),
        tool_type: "function".into(),
        function: FunctionCall {
            name: name.into(),
            arguments: r#"{"cmd":"cat data"}"#.into(),
        },
    }
}

fn receipt(id: u64) -> Value {
    json!({
        "command_id":id, "status":"completed", "exit_code":0,
        "output":format!("{id} {}", "one two three four\n".repeat(180)),
        "candidate_update":{"omitted":0,"guidance":"keep the earlier version"}
    })
}

fn history(n: u64) -> Vec<Message> {
    let mut rows = vec![Message::user("Inspect this workspace")];
    for id in 1..=n {
        let key = format!("call-{id}");
        rows.push(Message::assistant(
            "",
            Some(vec![call(&key, "exec_command")]),
        ));
        rows.push(Message::tool_result(key, receipt(id).to_string()));
    }
    rows
}

fn preview(id: u64, text: &str) -> Option<Value> {
    (receipt(id)["output"] == text).then(|| json!({
        "output":"one … four",
        "context_preview":{"omitted_bytes":text.len()-8},
        "output_log":{"session_id":format!("receipt-{id}"),"start_offset":0,"end_offset":text.len()},
        "command_id":999,"exit_code":1
    }))
}

fn grouped_outputs(
    rows: &[Message],
    preview: impl FnMut(u64, &str) -> Option<Value>,
) -> ToolHistoryProjection {
    project(rows, ContextManagementStrategy::RetrievalWindow, preview)
}

#[test]
fn exact_receipt_budget_is_inclusive_and_never_touches_the_latest_pair_of_batches() {
    let mut rows = history(3);
    for extra in [0, 1] {
        let mut value = receipt(1);
        value["output"] = json!("");
        let len = RECEIPT_BUDGET_BYTES + extra - value.to_string().len();
        value["output"] = json!("a ".repeat(len.div_ceil(2))[..len]);
        rows[2].content = value.to_string();
        let changes = project(&rows, ContextManagementStrategy::StateFirst, |id, _| {
            assert_eq!(id, 1);
            preview(id, receipt(id)["output"].as_str().unwrap())
        });
        assert_eq!(changes.len(), extra);
    }
}

fn adaptive(rows: &[Message]) -> ToolHistoryProjection {
    project(rows, ContextManagementStrategy::StateFirst, preview)
}

#[test]
fn pressure_advances_only_output_previews_and_stops_when_the_budget_fits() {
    let rows = history(5);
    let two = &rows[..9];
    assert!(rows[2].content.len() * 2 < RECEIPT_BUDGET_BYTES);
    assert!(rows[2].content.len() * 3 > RECEIPT_BUDGET_BYTES);
    assert!(adaptive(two).is_empty());
    assert!(older_batches(&rows).unwrap().is_empty());
    let projection = adaptive(&rows);
    assert_eq!(projection.len(), 1);
    assert!(projection.contains_key(&rows[2].id));
    assert_eq!(projection, adaptive(&rows));
    assert!(grouped_outputs(&rows, preview).is_empty());
    let mut wire = rows.clone();
    project_tool_history(&mut wire, &projection);
    let used = wire[2].content.len() + wire[4].content.len() + wire[6].content.len();
    assert!(used <= RECEIPT_BUDGET_BYTES);
    assert_eq!(
        serde_json::to_value(&wire[3..]).unwrap(),
        serde_json::to_value(&rows[3..]).unwrap()
    );
}

#[test]
fn charges_grouped_previews_instead_of_their_originals_and_preserves_recent_batches() {
    let rows = history(8);
    let changes = adaptive(&rows);
    let grouped = grouped_outputs(&rows, preview);
    assert_eq!(grouped.len(), 4);
    let used = grouped.values().map(|(_, text)| text.len()).sum::<usize>()
        + rows[10].content.len()
        + rows[12].content.len();
    assert!(used > RECEIPT_BUDGET_BYTES);
    assert_eq!(changes.len(), 5);
    assert!(changes.contains_key(&rows[10].id));
    assert!(!changes.contains_key(&rows[12].id));
    assert!(!changes.contains_key(&rows[14].id));
    assert!(!changes.contains_key(&rows[16].id));
}

#[test]
fn protected_unavailable_and_duplicate_receipts_do_not_displace_an_eligible_output() {
    let mut rows = history(5);
    rows[2].never_compress = true;
    assert!(adaptive(&rows).is_empty());
    rows[2].never_compress = false;
    assert!(
        project(&rows, ContextManagementStrategy::StateFirst, |id, text| {
            if id == 1 {
                None
            } else {
                preview(id, text)
            }
        })
        .is_empty()
    );
    rows[2].content = rows[4].content.clone();
    assert!(adaptive(&rows).is_empty());
    for key in ["verification", "output_omitted_bytes", "session_id"] {
        let mut first = receipt(1);
        first[key] = json!(1);
        rows[2].content = first.to_string();
        assert!(adaptive(&rows).is_empty());
    }
    rows.push(Message::user("Another request"));
    assert!(adaptive(&rows).is_empty());
}

#[test]
fn changes_only_old_output_in_steps_and_preserves_the_durable_history() {
    let rows = history(10);
    let original = serde_json::to_value(&rows).unwrap();
    let projected = |count: usize| grouped_outputs(&rows[..1 + 2 * count], preview);
    assert!(projected(5).is_empty());
    assert_eq!(projected(6), projected(9));
    assert_eq!(projected(6).len(), 4);
    let changes = projected(10);
    assert_eq!(changes.len(), 8);
    let mut wire = rows.clone();
    project_tool_history(&mut wire, &changes);
    for (i, row) in wire.iter().enumerate() {
        let mut expected = original[i].clone();
        if (1..=16).contains(&i) && i.is_multiple_of(2) {
            let mut result = receipt((i / 2) as u64);
            let patch = preview((i / 2) as u64, result["output"].as_str().unwrap()).unwrap();
            for key in ["output", "context_preview", "output_log"] {
                result[key] = patch[key].clone();
            }
            assert_eq!(serde_json::from_str::<Value>(&row.content).unwrap(), result);
            expected["content"] = json!(row.content);
        }
        assert_eq!(serde_json::to_value(row).unwrap(), expected);
    }
    assert_eq!(serde_json::to_value(&rows).unwrap(), original);
    let mut changed = rows;
    changed[2].content = "redacted".into();
    project_tool_history(&mut changed, &changes);
    assert_eq!(changed[2].content, "redacted");
}

#[test]
fn repeated_command_identity_cannot_multiply_preview_allocations_or_hide_recent_calls() {
    let mut rows = history(10);
    rows[4].content = rows[2].content.clone();
    let changes = grouped_outputs(&rows, preview);
    assert_eq!(changes.len(), 7);
    assert!(changes.contains_key(&rows[2].id));
    assert!(!changes.contains_key(&rows[4].id));
    let mut wire = rows.clone();
    project_tool_history(&mut wire, &changes);
    for index in [0, 4, 17, 18, 19, 20] {
        assert_eq!(wire[index].content, rows[index].content);
    }
    for (after, before) in wire.iter().zip(&rows) {
        assert_eq!(after.tool_call_id, before.tool_call_id);
        assert_eq!(after.tool_calls, before.tool_calls);
    }
}

#[test]
fn counts_batches_and_respects_pins_even_on_parallel_siblings() {
    let mut rows = history(6);
    rows[1]
        .tool_calls
        .as_mut()
        .unwrap()
        .push(call("other", "Read"));
    rows.insert(2, Message::tool_result("other", receipt(7).to_string()));
    let map = grouped_outputs(&rows, preview);
    assert_eq!(map.len(), 4);
    assert!(!map.contains_key(&rows[2].id));
    assert!(map.contains_key(&rows[3].id));
    assert!(!map.contains_key(&rows[11].id));
    rows[2].never_compress = true;
    rows[4].metadata = Some(json!({"hidden_from_ui":true}));
    rows[7].content_parts = Some(vec![]);
    rows[9].tool_success = Some(false);
    assert!(grouped_outputs(&rows, preview).is_empty());
}

#[test]
fn declines_unpaired_or_ambiguous_history_and_earlier_requests() {
    let mut rows = history(6);
    assert!(grouped_outputs(&rows[..rows.len() - 1], preview).is_empty());
    let mut ambiguous = rows.clone();
    ambiguous[3].id = rows[2].id.clone();
    assert!(grouped_outputs(&ambiguous, preview).is_empty());
    let mut duplicate = rows.clone();
    duplicate[3].tool_calls = rows[1].tool_calls.clone();
    duplicate[4].tool_call_id = rows[2].tool_call_id.clone();
    assert!(grouped_outputs(&duplicate, preview).is_empty());
    let mut orphan = rows.clone();
    orphan[2].tool_call_id = Some("other".into());
    assert!(grouped_outputs(&orphan, preview).is_empty());
    rows.push(Message::user("Another request"));
    assert!(grouped_outputs(&rows, preview).is_empty());
}

#[test]
fn never_shortens_evidence_polls_partial_output_or_unavailable_logs() {
    for (key, value) in [
        ("status", json!("running")),
        ("exit_code", json!(1)),
        ("session_id", json!("active")),
        ("error", json!("incomplete")),
        ("polling", json!({})),
        ("output_log", json!({})),
        ("context_preview", json!({})),
        ("verification", json!({})),
        ("behavior", json!({"outcome":"regressed"})),
        ("host_observation", json!({})),
        ("assumption_request", json!("keep this reminder")),
        ("assumption_check", json!({})),
        ("output_omitted_bytes", json!(1)),
        ("command_id", Value::Null),
    ] {
        let mut result = receipt(1);
        result[key] = value;
        assert!(shorter_receipt(&result.to_string(), &mut |_, _| panic!(
            "unexpected read: {key}"
        ))
        .is_none());
    }
    let original = receipt(1).to_string();
    assert!(shorter_receipt(&format!("{original}\nfeedback"), &mut preview).is_none());
    assert!(shorter_receipt(&original, &mut |_, _| None).is_none());
    assert!(shorter_receipt(&original, &mut |_, _| Some(json!({"output":"short"}))).is_none());
    let mut result = receipt(1);
    result["output"] = json!(" ".repeat(2000));
    assert!(
        shorter_receipt(&result.to_string(), &mut |_, _| Some(json!({
            "output":"one two three ".repeat(60),"context_preview":{},"output_log":{}
        })))
        .is_none()
    );
}

#[test]
fn requires_declared_log_reader_in_an_ordinary_stateless_root() {
    let mut session = Session::new("ordinary", "model");
    let reader = ToolSchema {
        schema_type: "function".into(),
        function: FunctionSchema {
            name: "write_stdin".into(),
            description: String::new(),
            parameters: json!({"properties":{
                "session_id":{"type":"string"},
                "command_id":{"type":"integer"},
                "output_offset":{"type":"integer"}
            }}),
        },
    };
    let wire = std::slice::from_ref(&reader);
    assert!(can_read_receipts(&session, wire, None, false));
    assert!(for_request(
        &session,
        &history(6),
        wire,
        None,
        false,
        ContextManagementStrategy::StateFirst
    )
    .is_empty());
    assert!(!can_read_receipts(&session, &[], None, false));
    for field in ["command_id", "output_offset", "session_id"] {
        let mut partial = reader.clone();
        partial.function.parameters["properties"][field] = Value::Null;
        assert!(!can_read_receipts(&session, &[partial], None, false));
    }
    assert!(!can_read_receipts(&session, wire, None, true));
    assert!(!can_read_receipts(
        &session,
        wire,
        Some(ProviderProtocol::GeminiGenerateContentV1Beta),
        false
    ));
    session.kind = SessionKind::Child;
    assert!(!can_read_receipts(&session, wire, None, false));
    session.kind = SessionKind::Root;
    session.metadata.insert(
        SESSION_RESPONSES_PREVIOUS_RESPONSE_ID_KEY.into(),
        "previous".into(),
    );
    assert!(!can_read_receipts(&session, wire, None, false));
}

fn long_calls() -> Vec<Message> {
    let mut rows = history(6);
    for row in &mut rows {
        for call in row.tool_calls.iter_mut().flatten() {
            call.function.arguments =
                json!({"cmd":format!("echo ok # {}", "sample words 界 ".repeat(220))}).to_string();
        }
    }
    rows
}

#[test]
fn context_pressure_uses_current_budget_after_output_previews() {
    use bamboo_compression::TokenBudget;

    let rows = long_calls();
    let mut session = Session::new("ordinary", "model");
    session.token_budget = None;
    let history = TranscriptProjection {
        results: grouped_outputs(&rows, preview),
        ..Default::default()
    };
    assert_eq!(history.results.len(), 4);
    assert_eq!(history.context_pressure(&session, &rows), None);
    session.token_budget = Some(TokenBudget::for_model(0));
    assert_eq!(history.context_pressure(&session, &rows), None);

    // Pick a window where the ordinary receipt previews alone relieve
    // pressure. Only the cumulative argument budget applies in that case.
    let raw = TranscriptProjection::default();
    let before = raw.message_tokens(&rows);
    let after = history.message_tokens(&rows);
    assert!(before > after);
    let budget = TokenBudget::for_model((before + after) * 5 / 8);
    let trigger = budget.compression_trigger_context_tokens();
    assert!(after < trigger && trigger <= before);
    session.token_budget = Some(budget);
    assert_eq!(raw.context_pressure(&session, &rows), Some(true));
    assert_eq!(history.context_pressure(&session, &rows), Some(false));
    let mut wire = rows.clone();
    history.apply(&mut wire);
    assert_eq!(wire[1].tool_calls, rows[1].tool_calls);
    assert_ne!(wire[2].content, rows[2].content);

    // Re-evaluate the current model's budget for each request.
    session.token_budget = Some(TokenBudget::for_model(after));
    assert_eq!(history.context_pressure(&session, &rows), Some(true));
    session.token_budget = Some(TokenBudget::for_model(1_000_000));
    assert_eq!(history.context_pressure(&session, &rows), Some(false));
}

fn shortened(source: &[Message], messages: &[Message]) -> TranscriptProjection {
    let mut history = TranscriptProjection::default();
    history.project_arguments(source, messages, |id, _, call, _| {
        assert_eq!(call, format!("call-{id}"));
        Some(json!({"cmd":format!("# archived {id}")}).to_string())
    });
    history
}

#[test]
fn only_shortens_older_confirmed_arguments_and_keeps_call_pairing_and_output() {
    let source = long_calls();
    let stable = serde_json::to_value(&source).unwrap();
    let mut wire = source.clone();
    let changes = shortened(&source, &wire);
    assert_eq!(changes.arguments.len(), 4);
    changes.apply(&mut wire);
    let mut expected = source.clone();
    for id in 1..=4 {
        expected[2 * id - 1].tool_calls.as_mut().unwrap()[0]
            .function
            .arguments = json!({"cmd":format!("# archived {id}")}).to_string();
    }
    assert_eq!(
        serde_json::to_value(&wire).unwrap(),
        serde_json::to_value(&expected).unwrap()
    );
    assert_eq!(serde_json::to_value(&source).unwrap(), stable);

    let mut stale = source.clone();
    stale[2].content = "filtered".into();
    stale[3].never_compress = true;
    stale[5].tool_calls.as_mut().unwrap()[0].function.arguments = "{}".into();
    stale[8].tool_success = Some(false);
    let before = serde_json::to_value(&stale).unwrap();
    changes.apply(&mut stale);
    assert_eq!(serde_json::to_value(&stale).unwrap(), before);
}

#[test]
fn refuses_protected_transformed_stale_failed_partial_and_evidentiary_commands() {
    let mut original = long_calls();
    let mut prepared = original.clone();
    original[1].never_compress = true;
    prepared[3].metadata = Some(json!({"hidden_from_ui":true}));
    prepared[5].tool_calls.as_mut().unwrap()[0]
        .function
        .arguments
        .push(' ');
    prepared[8].tool_success = Some(false);
    assert!(shortened(&original, &prepared).is_empty());

    for (key, field) in [
        ("status", json!("running")),
        ("exit_code", json!(1)),
        ("session_id", json!("active")),
        ("error", json!("incomplete")),
        ("verification", json!({})),
        ("behavior", json!({"outcome":"regressed"})),
        ("host_observation", json!({})),
        ("assumption_request", json!("keep this reminder")),
        ("assumption_check", json!({})),
        ("output_omitted_bytes", json!(1)),
    ] {
        let mut rows = long_calls();
        let mut result = receipt(1);
        result[key] = field;
        rows[2].content = result.to_string();
        assert!(!shortened(&rows, &rows).arguments.contains_key("call-1"));
    }
    let mut rows = long_calls();
    rows.push(Message::user("New task"));
    assert!(shortened(&rows, &rows).is_empty());
}

#[test]
fn ignores_argument_markers_costlier_than_the_original() {
    let mut rows = long_calls();
    for row in &mut rows {
        for call in row.tool_calls.iter_mut().flatten() {
            call.function.arguments = json!({"cmd": " ".repeat(4096)}).to_string();
        }
    }
    let mut changes = TranscriptProjection::default();
    changes.project_arguments(&rows, &rows, |_, _, _, _| {
        Some("word1 word2 word3 ".repeat(60))
    });
    assert!(changes.is_empty());
}
