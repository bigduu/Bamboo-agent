use super::*;
use bamboo_domain::prompt_frame::FrameSection;
use serde_json::{json, Value};

const SAMPLE: &str = include_str!("../../fixtures/frame-replay-v1.jsonl");
const RATES: Rates = Rates {
    read: 0.1,
    creation: Some(2.0),
};

fn rows() -> Vec<Value> {
    SAMPLE
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

fn run(rows: &[Value], rates: Rates) -> Report {
    let data = rows
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    replay(data.as_bytes(), rates).unwrap()
}

#[test]
fn fixed_budget_prices_only_disjoint_buckets_and_exposes_unexplained_drops() {
    let report = replay(SAMPLE.as_bytes(), RATES).unwrap();
    let [first, change, stable] = report.calls.as_slice() else {
        panic!()
    };
    assert_eq!(report.framed_calls, 3);
    assert_eq!(report.comparable_read_pairs, 2);
    assert_eq!(first.change.transition, Transition::FirstObservation);
    assert_eq!(first.input_units, Some(38.)); // 10 fresh + 8 read + 20 created
    assert_eq!(change.change.transition, Transition::PrefixChanged);
    assert_eq!(
        change.change.first_changed_section,
        Some(FrameSection::System)
    );
    assert_eq!(change.change.read_drop, Some(60));
    assert_eq!(change.scenario_recovered_reads, 50); // capped by creation
    assert_eq!(stable.change.transition, Transition::UnexplainedReadDrop);
    assert_eq!(stable.read, Some(0));
    assert_eq!(stable.scenario_recovered_reads, 0);
    assert_eq!(report.observed_input_units, Some(38. + 132. + 140.));
    assert_eq!(report.scenario_input_units, Some(215.));
    let json = serde_json::to_string(&report).unwrap();
    assert!(!json.contains("call-1") && !json.contains("sha256") && !json.contains("demo"));
}

#[test]
fn missing_and_invalid_usage_are_not_zero_and_writes_never_inflate_inputs() {
    let mut entries = rows();
    entries[0]["model_call"]["usage"]["cache_creation_input_tokens"] = Value::Null;
    entries[1]["model_call"]["usage"]["cache_read_input_tokens"] = Value::Null;
    entries[1]["cache_read_input_tokens"] = json!(0);
    entries[2]["model_call"]["usage"]["cache_creation_input_tokens"] = json!(101);
    let report = run(&entries, RATES);
    assert_eq!(report.priced_calls, 0);
    assert_eq!(report.observed_input_units, None);
    assert_eq!(report.calls[1].read, None);
    assert_eq!(report.calls[2].change.read_drop, None);
    let read_only = run(
        &entries,
        Rates {
            creation: None,
            ..RATES
        },
    );
    assert_eq!(read_only.calls[0].input_units, Some(28.));
    assert_eq!(read_only.calls[0].write, Some(90));
    assert!(replay(
        SAMPLE.as_bytes(),
        Rates {
            read: f64::NAN,
            ..RATES
        }
    )
    .is_err());
}

#[test]
fn history_resets_and_policy_changes_suppress_the_recovery_scenario() {
    let mut entries = rows();
    for row in &mut entries[1..] {
        row["model_context_epoch"] = json!(2);
        row["model_context_reset_reason"] = json!("compression");
    }
    let report = run(&entries, RATES);
    assert_eq!(report.calls[1].change.transition, Transition::EpochChanged);
    assert_eq!(report.calls[1].scenario_recovered_reads, 0);
    assert_eq!(report.calls[2].change.reset, None);
    assert_eq!(
        report.calls[2].change.transition,
        Transition::UnexplainedReadDrop
    );

    let mut entries = rows();
    entries[1]["prompt_frame"]["policy"]["reasoning_effort"] = json!("high");
    let report = run(&entries, RATES);
    assert_eq!(report.calls[1].change.policy_changed, Some(true));
    assert_eq!(report.calls[1].change.effort_changed, Some(true));
    assert_eq!(report.calls[1].scenario_recovered_reads, 0);
    assert_eq!(report.calls[2].change.transition, Transition::PolicyChanged);
}

#[test]
fn scopes_legacy_journals_and_partial_lines_never_bridge_gaps() {
    for field in ["provider", "model", "session_id"] {
        let mut entries = rows();
        entries[1][field] = json!("other");
        let report = run(&entries, RATES);
        assert_eq!(report.calls[1].change.transition, Transition::ScopeChanged);
        assert_eq!(report.calls[1].change.read_drop, None);
    }
    let mut entries = rows();
    entries[1]["prompt_frame"]["session_birth_us"] = json!(2);
    assert_eq!(
        run(&entries, RATES).calls[1].change.transition,
        Transition::ScopeChanged
    );
    entries[1] = json!({"session_id":"demo","provider":"provider","model":"model","input_tokens":99,"cache_read_input_tokens":0});
    let report = run(&entries, RATES);
    assert_eq!(
        report.calls[1].change.transition,
        Transition::MissingEvidence
    );
    assert_eq!(report.calls[1].read, None);
    assert_eq!(
        report.calls[2].change.transition,
        Transition::MissingEvidence
    );
    let data = format!("{}\n{}\n{{\n{}\n{{", entries[0], entries[0], entries[2]);
    let report = replay(data.as_bytes(), RATES).unwrap();
    assert_eq!(report.duplicate_calls, 1);
    assert_eq!(report.malformed_lines, 2);
    assert_eq!(
        report.calls[1].change.transition,
        Transition::FirstObservation
    );
    assert_eq!(report.priced_calls, 2);
}

#[test]
fn stateful_continuations_and_failed_calls_cannot_claim_recovered_reads() {
    let mut entries = rows();
    for row in &mut entries {
        row["prompt_frame"]["policy"]["continuation"] = json!(true);
    }
    let report = run(&entries, RATES);
    assert_eq!(report.observed_input_units, report.scenario_input_units);
    entries[1]["model_call"]["status"] = json!("error");
    let report = run(&entries, RATES);
    assert_eq!(report.framed_calls, 2);
    assert_eq!(report.comparable_read_pairs, 0);
    assert_eq!(report.priced_calls, 3);
    assert_eq!(
        report.calls[2].change.transition,
        Transition::MissingEvidence
    );
}
