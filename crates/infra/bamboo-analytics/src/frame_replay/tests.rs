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

fn paired_rows() -> (Vec<Value>, Vec<Value>) {
    let mut baseline = rows();
    for (i, row) in baseline.iter_mut().enumerate() {
        row["model_call"]["provider"] = row["provider"].clone();
        row["model_call"]["model"] = row["model"].clone();
        row["benchmark"] = json!({
            "source": "synthetic", "case_id": format!("case-{i}"),
            "input_budget": 100, "passed": i != 0, "latency_ms": ([10, 12, 30][i])
        });
    }
    let mut candidate = baseline.clone();
    for (i, row) in candidate.iter_mut().enumerate() {
        row["model_call"]["call_id"] = json!(format!("other-{i}"));
        row["model_call"]["event_id"] = json!(format!("other-event-{i}"));
        row["prompt_frame"]["sections"] = baseline[0]["prompt_frame"]["sections"].clone();
        row["model_call"]["usage"]["cache_read_input_tokens"] = json!([80, 70, 30][i]);
        row["model_call"]["usage"]["cache_creation_input_tokens"] = json!([10, 0, 20][i]);
        row["benchmark"]["passed"] = json!(i != 1);
        row["benchmark"]["latency_ms"] = json!([8, 14, 20][i]);
    }
    (baseline, candidate)
}

fn paired(a: &[Value], b: &[Value], rates: Rates) -> io::Result<PairedReport> {
    let encode = |rows: &[Value]| {
        rows.iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n")
    };
    replay_paired(encode(a).as_bytes(), encode(b).as_bytes(), rates)
}

#[test]
fn paired_replay_keeps_quality_and_latency_changes_visible_at_equal_budgets() {
    let (a, b) = paired_rows();
    let r = paired(&a, &b, RATES).unwrap();
    assert_eq!((r.pairs, r.input_budget), (3, 300));
    assert_eq!(
        (r.baseline.input_tokens, r.candidate.input_tokens),
        (300, 300)
    );
    assert_eq!(
        (r.baseline.read_tokens, r.candidate.read_tokens),
        (100, 180)
    );
    assert_eq!(
        (r.baseline.input_units, r.candidate.input_units),
        (310., 168.)
    );
    assert_eq!((r.baseline.passed, r.candidate.passed), (2, 2));
    assert_eq!((r.quality_wins, r.quality_losses), (1, 1));
    assert_eq!((r.baseline.latency_ms, r.candidate.latency_ms), (52, 42));
    assert_eq!((r.faster, r.slower), (2, 1));
    let output = serde_json::to_string(&r).unwrap();
    assert!(output.contains("synthetic"));
    for omitted in ["case-0", "other-1", "sha256", "scenario", "demo"] {
        assert!(!output.contains(omitted));
    }
}

#[test]
fn paired_replay_requires_pricing_evidence_for_both_arms() {
    let (a, mut b) = paired_rows();
    b[1]["model_call"]["usage"]["cache_creation_input_tokens"] = Value::Null;
    assert!(paired(&a, &b, RATES).is_err());
    let rates = Rates {
        creation: None,
        ..RATES
    };
    let r = paired(&a, &b, rates).unwrap();
    assert_eq!(
        (r.baseline.input_units, r.candidate.input_units),
        (210., 138.)
    );
    b[1]["model_call"]["usage"]["cache_read_input_tokens"] = Value::Null;
    assert!(paired(&a, &b, rates).is_err());
}

#[test]
fn paired_replay_rejects_incomplete_or_unmatched_traffic() {
    let (a, b) = paired_rows();
    assert!(paired(&[], &[], RATES).is_err());
    assert!(paired(&a, &b[..2], RATES).is_err());
    assert!(paired(&a[..2], &b, RATES).is_err());
    assert!(paired(&a, &a, RATES).is_err());
    assert!(paired(&a, &b, Rates { read: -1., ..RATES }).is_err());
    for (path, value) in [
        ("/benchmark/source", json!("recorded")),
        ("/benchmark/case_id", json!("different")),
        ("/benchmark/input_budget", json!(101)),
        ("/benchmark/passed", Value::Null),
        ("/benchmark/latency_ms", Value::Null),
        ("/provider", json!("different")),
        ("/model", json!("different")),
        ("/model_context_epoch", json!(2)),
        ("/model_call/call_id", b[0]["model_call"]["call_id"].clone()),
        ("/model_call/status", json!("failed")),
        ("/model_call/usage/input_tokens", json!(101)),
        ("/prompt_frame", Value::Null),
    ] {
        let mut invalid = b.clone();
        *invalid[1].pointer_mut(path).unwrap() = value;
        assert!(paired(&a, &invalid, RATES).is_err(), "{path}");
    }
    for (path, value) in [
        ("/provider", json!("different")),
        ("/benchmark/case_id", json!("case-0")),
        ("/benchmark/input_budget", json!(99)),
        ("/benchmark/source", json!("recorded")),
    ] {
        let (mut left, mut right) = paired_rows();
        *left[1].pointer_mut(path).unwrap() = value.clone();
        *right[1].pointer_mut(path).unwrap() = value;
        assert!(paired(&left, &right, RATES).is_err(), "{path}");
    }
}

#[test]
fn paired_replay_allows_independent_sessions_but_not_route_or_birth_changes() {
    let (a, mut b) = paired_rows();
    for row in &mut b {
        row["session_id"] = json!("candidate");
        row["model_call"]["session_id"] = json!("candidate");
        row["prompt_frame"]["session_birth_us"] = json!(8);
    }
    assert_eq!(paired(&a, &b, RATES).unwrap().pairs, 3);
    for field in ["provider", "model"] {
        let mut changed = b.clone();
        changed[0]["model_call"][field] = json!("other");
        assert!(paired(&a, &changed, RATES).is_err());
    }
    b[2]["prompt_frame"]["session_birth_us"] = json!(9);
    assert!(paired(&a, &b, RATES).is_err());
}

#[test]
fn paired_replay_requires_nonblank_call_and_route_evidence_even_if_both_arms_agree() {
    for field in ["provider", "model"] {
        for missing in [Value::Null, json!("  ")] {
            let (mut a, mut b) = paired_rows();
            for row in a.iter_mut().chain(&mut b) {
                row["model_call"][field] = missing.clone();
            }
            assert!(paired(&a, &b, RATES).is_err(), "nested {field}");
        }
        let (mut a, mut b) = paired_rows();
        for row in a.iter_mut().chain(&mut b) {
            row[field] = json!("  ");
        }
        assert!(paired(&a, &b, RATES).is_err(), "outer {field}");
    }
    let (a, mut b) = paired_rows();
    b[0]["model_call"]["call_id"] = json!(" ");
    assert!(paired(&a, &b, RATES).is_err());
    let (a, mut b) = paired_rows();
    for row in &mut b {
        row["session_id"] = json!(" ");
        row["model_call"]["session_id"] = json!(" ");
    }
    assert!(paired(&a, &b, RATES).is_err());
}
