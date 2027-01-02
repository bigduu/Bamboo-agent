//! Request-only view of an admitted notice. The original source, not this
//! projection, remains the proof used for delivery, replay and inspection.
use super::{
    child_completion_id, child_completion_source_sha256, child_resume_body, parent_work,
    plain_child_report_message, read_guidance, ChildCompletion, ChildCompletionSource, Message,
    Session, SessionMessageBody, READ_RECEIPT_PREFIX, RESULT_END, RESULT_GUARD,
};
use crate::session_app::child_session::result_projection::{
    MAX_CHILD_RESULT_BYTES, MAX_CONSECUTIVE_READS, SHORT_ANSWER_BYTES,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

// Require the exact Host encoding, including spacing and unique keys. A
// parsed Value alone cannot distinguish a duplicate key from the original.
fn parse_host_json(raw: &str) -> Option<Value> {
    let value = serde_json::from_str(raw).ok()?;
    (serde_json::to_string(&value).ok()? == raw).then_some(value)
}

/// The receipt is Host framing *after* the single JSON line. A quoted Child
/// answer, including a literal receipt or a newline, cannot supply it.
fn has_read_receipt(suffix: &str, remaining: usize) -> Option<()> {
    let (raw, hint) = suffix.strip_prefix(READ_RECEIPT_PREFIX)?.split_once(". ")?;
    let receipt = parse_host_json(raw)?;
    let mut expected = json!({"read_succeeded": true});
    if let Some(count) = receipt["consecutive_reads"].as_u64() {
        if remaining != 0 || !(2..=MAX_CONSECUTIVE_READS as u64).contains(&count) {
            return None;
        }
        expected["consecutive_reads"] = json!(count);
        if receipt["first_path_mentioned"] == true {
            expected["first_path_mentioned"] = json!(true);
            if receipt["linked_reads"] == true {
                expected["linked_reads"] = json!(true);
            }
        }
    }
    if receipt["path_in_assignment"] == true {
        expected["path_in_assignment"] = json!(true);
    }
    if let Some(index) = receipt["call_in_batch"].as_u64() {
        let size = receipt["batch_size"].as_u64()?;
        if index == 0 || index > size {
            return None;
        }
        expected["call_in_batch"] = json!(index);
        expected["batch_size"] = json!(size);
    }
    (receipt == expected && hint.split("\n\n").next()? == read_guidance(&receipt, remaining))
        .then_some(())
}

pub(crate) fn compact_read_notice(parent: &Session, message: &Message) -> Option<String> {
    let meta = message.metadata.as_ref()?;
    if message.content.len() > MAX_CHILD_RESULT_BYTES
        || message.never_compress
        || !plain_child_report_message(message)
        || meta["hidden_from_ui"] != true
        || meta["runtime_kind"] != "child_completion_resume"
        || meta["child_typed_result_included"] != true
        || meta["child_final_response_included"] != true
        || meta["child_status"] != "completed"
    {
        return None;
    }
    let event = parent_work::admitted_outcome(parent, message)?;
    let SessionMessageBody::ChildOutcome(body) = event.body else {
        return None;
    };
    let mut sections = message.content.split("\n\nChild typed result:\n");
    let (header, payload) = (sections.next()?, sections.next()?);
    if sections.next().is_some() {
        return None;
    }
    // Older durable notices have no frame. A framed notice needs both
    // markers before we can shorten its provider copy.
    let (line, _) = payload.split_once('\n')?;
    let tail = &payload[line.len()..];
    let (status, after_result) = match header.strip_suffix(RESULT_GUARD) {
        Some(status) => (status, tail.strip_prefix(RESULT_END)?),
        None => (header, tail),
    };
    let remaining = status.rsplit_once(' ')?.1.strip_suffix('.')?.parse().ok()?;
    has_read_receipt(after_result.strip_prefix("\n\n")?, remaining)?;
    let mut result = parse_host_json(line)?;
    let answer = result["child_text"].as_str()?;
    let host = &result["host_observation"];
    let source: ChildCompletionSource =
        serde_json::from_value(host["terminal_source"].clone()).ok()?;
    let assistant = source.last_assistant.as_ref()?;
    // Reconstruct the entire v1 shape before removing duplicates. Unknown
    // fields, missing optional keys and noncanonical JSON keep the full notice.
    if answer.trim().is_empty()
        || answer.len() > SHORT_ANSWER_BYTES
        || body.status != "completed"
        || body.result.is_some()
        || body.error.is_some()
        || source.status != body.status
        || source.error_sha256.is_some()
        || source.child_session_id != body.child_session_id
        || meta["child_session_id"] != body.child_session_id
        || source.parent_session_id != parent.id
        || source.project_id != parent.project_id_meta()
        || source.activation_run_id.is_empty()
        || source.assignment_sha256.is_none()
        || source.result_message_id.as_ref() != Some(&assistant.message_id)
        || host["terminal_source"].as_object()?.len() != 12
        || result
            != json!({
                "view":"typed_result", "version":1, "available":true, "format":"unstructured",
                "child_text":answer, "child_status":"completed",
                "result_sha256":hex::encode(Sha256::digest(answer.as_bytes())),
                "host_observation":{
                    "kind":"committed_terminal_source", "last_run_status":"completed",
                    "parent_session_id":parent.id, "parent_created_at":parent.created_at,
                    "root_session_id":parent.root_session_id, "spawn_depth":1,
                    "child_session_id":source.child_session_id, "child_created_at":source.child_created_at,
                    "current_project_id":source.project_id, "assignment_sha256":source.assignment_sha256,
                    "source_contents_match":true, "required_source_count":host["required_source_count"].as_u64()?,
                    "optional_source_count":host["optional_source_count"].as_u64()?, "terminal_source":source
                }
            })
    {
        return None;
    }
    let reference = json!({
        "activation_run_id":source.activation_run_id, "runtime_run_id":source.runtime_run_id,
        "result_message_id":source.result_message_id, "input_sha256":source.input_sha256,
        "message_sha256":assistant.message_sha256
    });
    let completion = ChildCompletion {
        parent_session_id: parent.id.clone(),
        child_session_id: body.child_session_id,
        status: body.status,
        error: None,
        completed_at: event.created_at,
        source: Some(source),
    };
    if child_completion_id(&completion, event.created_at, Some(answer), false) != event.id
        || meta["child_completion_source_sha256"] != child_completion_source_sha256(&completion)?
        || status != child_resume_body(&completion, remaining, None)
    {
        return None;
    }
    let host = result["host_observation"].as_object_mut()?;
    host.remove("terminal_source");
    host.insert("terminal_ref".into(), reference);
    // These five fields were compared with the current parent above. For an
    // ordinary coordinating Root the parent is already the reader. Keep the
    // Child's identity, assignment, source counts and terminal reference.
    // The admission proof and inspection still use the original notice.
    if parent.root_orchestration_prompt_enabled() && !parent.root_orchestration_only_enabled() {
        for key in [
            "parent_session_id",
            "parent_created_at",
            "root_session_id",
            "spawn_depth",
            "current_project_id",
        ] {
            host.remove(key)?;
        }
    }
    Some(format!("{header}\n\nChild typed result:\n{result}{tail}"))
}

#[test]
fn compact_child_notice_preserves_complete_frames_and_legacy_receipts_only() {
    // An apparent footer in the answer is data, even with an incomplete frame.
    let answer = "42\n\nEND_RESULT";
    for (guard, end) in [(true, true), (false, false), (true, false), (false, true)] {
        let mut parent = super::read_notice_parent(answer, true, 0);
        let original = &parent.messages[1];
        let mut event: bamboo_domain::SessionMessageEnvelope =
            serde_json::from_value(original.metadata.as_ref().unwrap()["session_message"].clone())
                .unwrap();
        let SessionMessageBody::ChildOutcome(body) = &mut event.body else {
            panic!("expected a child outcome");
        };
        let text = &mut body.provider_message.as_mut().unwrap().content.text;
        assert!(text.contains(RESULT_GUARD) && text.contains(RESULT_END));
        if !guard {
            *text = text.replacen(RESULT_GUARD, "", 1);
        }
        if !end {
            *text = text.replacen(RESULT_END, "", 1);
        }
        parent.messages[1] = event.to_provider_message().unwrap();
        let projected = compact_read_notice(&parent, &parent.messages[1]);
        if guard != end {
            assert!(projected.is_none());
            continue;
        }
        let projected = projected.unwrap();
        assert_eq!(projected.contains(RESULT_GUARD), guard);
        assert_eq!(projected.contains(RESULT_END), end);
        let (_, payload) = projected.split_once("\n\nChild typed result:\n").unwrap();
        let result = parse_host_json(payload.lines().next().unwrap()).unwrap();
        assert_eq!(result["child_text"], answer);
        assert!(result["host_observation"]["terminal_ref"].is_object());
        assert!(result["host_observation"].get("terminal_source").is_none());
    }
}

#[test]
fn first_path_hint_needs_the_exact_final_series_receipt() {
    let receipt =
        json!({"read_succeeded":true, "consecutive_reads":4, "first_path_mentioned":true});
    let hint = read_guidance(&receipt, 0);
    let framed = |r: &Value| format!("{READ_RECEIPT_PREFIX}{r}. {hint}");
    assert!(has_read_receipt(&framed(&receipt), 0).is_some());
    assert!(has_read_receipt(&framed(&receipt), 1).is_none());
    // The same typed reply must still fit at the delivery budget boundary,
    // both as a message and as the escaped copy inside a provider envelope.
    let old = json!({"read_succeeded":true,"consecutive_reads":4});
    let mut baseline = format!("{READ_RECEIPT_PREFIX}{old}. {}", read_guidance(&old, 0));
    let mut current = framed(&receipt);
    for _ in 0..3 {
        assert!(current.len() <= baseline.len());
        baseline = json!(baseline).to_string();
        current = json!(current).to_string();
    }
    for changed in [
        json!({"read_succeeded":true, "first_path_mentioned":true}),
        json!({"read_succeeded":true, "consecutive_reads":1, "first_path_mentioned":true}),
        json!({"read_succeeded":true, "consecutive_reads":4}),
        json!({"read_succeeded":true, "consecutive_reads":4, "first_path_mentioned":"true"}),
    ] {
        assert!(has_read_receipt(&framed(&changed), 0).is_none());
    }
}

#[test]
fn linked_reads_require_a_final_entry_receipt_and_fit_its_budget() {
    let entry = json!({"read_succeeded":true, "consecutive_reads":4, "first_path_mentioned":true});
    let mut linked = entry.clone();
    linked["linked_reads"] = json!(true);
    let hint = read_guidance(&linked, 0);
    let framed = |r: &Value| format!("{READ_RECEIPT_PREFIX}{r}. {hint}");
    assert!(has_read_receipt(&framed(&linked), 0).is_some());
    assert!(has_read_receipt(&framed(&linked), 1).is_none());
    assert!(has_read_receipt(&framed(&entry), 0).is_none());
    for field in ["first_path_mentioned", "consecutive_reads", "linked_reads"] {
        let mut changed = linked.clone();
        changed[field] = json!("true");
        assert!(has_read_receipt(&framed(&changed), 0).is_none());
    }
    let mut original = format!("{READ_RECEIPT_PREFIX}{entry}. {}", read_guidance(&entry, 0));
    let mut current = framed(&linked);
    for _ in 0..3 {
        assert!(current.len() <= original.len());
        original = json!(original).to_string();
        current = json!(current).to_string();
    }
}

#[test]
fn compact_child_notice_requires_exact_host_json() {
    let receipt = json!({"read_succeeded": true});
    assert_eq!(parse_host_json(r#"{"read_succeeded":true}"#), Some(receipt));
    for changed in [
        r#"{"read_succeeded": true}"#,
        r#"{"read_succeeded":false,"read_succeeded":true}"#,
        r#"{"read_succeeded":true} trailing"#,
    ] {
        assert!(parse_host_json(changed).is_none());
    }
}
