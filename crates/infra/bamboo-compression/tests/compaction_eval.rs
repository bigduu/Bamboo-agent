#[path = "../examples/compaction_eval/replay.rs"]
mod replay;

use serde_json::{json, Value};

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/compaction_eval.json")).unwrap()
}

fn run(data: &Value, views: bool) -> Result<Value, String> {
    replay::evaluate(&data.to_string(), views)
}

#[test]
fn exact_evidence_and_archive_are_distinct_from_decision_errors() {
    let data = fixture();
    let report = run(&data, false).unwrap();
    assert_eq!(report, run(&data, false).unwrap());
    let row = &report["cases"][0];
    assert_eq!(row["probes"][0]["after"], "summary");
    assert_eq!(row["probes"][1]["after"], "absent");
    assert_eq!(row["probes"][1]["in_summary_input"], true);
    assert_eq!(row["probes"][2]["after"], "absent");
    assert_eq!(row["probes"][2]["in_summary_input"], false);
    assert_eq!(row["probes"][2]["archived_original"], true);
    assert_eq!(row["probes"][3]["after"], "original");
    assert_eq!(report["evidence"]["lost"], 2);
    assert_eq!(report["evidence"]["visible_before"], 4);
    assert_eq!(report["evidence"]["loss_rate"], 0.5);
    assert!(report["decisions"]["regression_rate"].is_null());
    assert!(!report.to_string().contains("BUILD_67"));
    let views = run(&data, true).unwrap();
    assert!(views.to_string().contains("BUILD_67"));
    assert!(!views.to_string().contains("probes"));
}

#[test]
fn paired_outcomes_require_the_same_prepared_views_and_correct_baseline() {
    let mut data = fixture();
    let row = run(&data, false).unwrap()["cases"][0].clone();
    data["cases"][0]["observations"] = json!({
        "before_sha256": row["before_sha256"], "after_sha256": row["after_sha256"],
        "expected":"REJECT",
        "pairs":[
            {"id":"1","before":"REJECT","after":"ACCEPT"},
            {"id":"2","before":"REJECT","after":"REJECT"},
            {"id":"3","before":"INSPECT","after":"REJECT"},
            {"id":"4","before":"ACCEPT","after":"INSPECT"}
        ]
    });
    let result = run(&data, false).unwrap();
    assert_eq!(result["decisions"]["pairs"], 4);
    assert_eq!(result["decisions"]["regressions"], 1);
    assert_eq!(result["decisions"]["recoveries"], 1);
    assert_eq!(result["decisions"]["regression_rate"], 0.5);
    assert_eq!(result["decisions"]["error_rate_after"], 0.5);
    assert_eq!(result["with_loss"]["pairs"], 4);
    assert_eq!(result["without_loss"]["pairs"], 0);
    assert!(!run(&data, true).unwrap().to_string().contains("expected"));
    data["cases"][0]["summary"] = json!("A different summary");
    assert!(run(&data, false).is_err());
}

#[test]
fn same_input_different_strategies_hide_different_lines() {
    let mut data = fixture();
    let baseline = run(&data, false).unwrap();
    data["strategy"] = json!("summary");
    let summary = run(&data, false).unwrap();
    data["strategy"] = json!("retrieval_window");
    assert!(run(&data, false).is_err());
    data["cases"][0].as_object_mut().unwrap().remove("summary");
    let window = run(&data, false).unwrap();
    for result in [&summary, &window] {
        assert_eq!(
            result["cases"][0]["before_sha256"],
            baseline["cases"][0]["before_sha256"]
        );
        assert_eq!(result["evidence"]["lost"], 1);
    }
    assert_eq!(summary["cases"][0]["probes"][2]["after"], "absent");
    assert_eq!(summary["cases"][0]["probes"][2]["in_summary_input"], true);
    assert_eq!(window["cases"][0]["probes"][2]["after"], "original");
    assert_eq!(window["cases"][0]["probes"][0]["after"], "absent");
}

#[test]
fn unobserved_or_wrong_baselines_cannot_inflate_regression_counts() {
    let mut data = fixture();
    let mut second = data["cases"][0].clone();
    second["id"] = json!("pinned");
    second["messages"][6]["never_compress"] = json!(true);
    second["messages"][2]["never_compress"] = json!(true);
    data["window_tokens"] = json!(16000);
    data["cases"].as_array_mut().unwrap().push(second);
    let row = run(&data, false).unwrap()["cases"][1].clone();
    data["cases"][1]["observations"] = json!({
        "before_sha256": row["before_sha256"], "after_sha256": row["after_sha256"],
        "expected":"REJECT", "pairs":[{"id":"control","before":"ACCEPT","after":"REJECT"}]
    });
    let result = run(&data, false).unwrap();
    assert_eq!(result["without_loss"]["recoveries"], 1);
    assert_eq!(result["with_loss"]["pairs"], 0);
    assert!(result["decisions"]["regression_rate"].is_null());
    let pairs = &mut data["cases"][1]["observations"]["pairs"];
    pairs
        .as_array_mut()
        .unwrap()
        .push(json!({"id":"control","before":"REJECT","after":"REJECT"}));
    assert!(run(&data, false).is_err());
}

#[test]
fn refuse_bad_sources_hidden_fields_and_infeasible_plans() {
    let mut data = fixture();
    for (key, value) in [
        ("message_id", json!("u2")),
        ("line", json!("Only accept")),
        ("line", json!("")),
    ] {
        let mut bad = data.clone();
        bad["cases"][0]["probes"][0][key] = value;
        assert!(run(&bad, false).is_err());
    }
    for (key, value) in [
        ("id", json!("u2")),
        ("reasoning", json!("hidden")),
        ("tool_call_id", json!("c1")),
        ("content", json!("Never deploy.")),
    ] {
        let mut bad = data.clone();
        bad["cases"][0]["messages"][1][key] = value;
        assert!(run(&bad, true).is_err());
    }
    data["cases"][0]["summary"] = json!("large ".repeat(3000));
    assert!(run(&data, false).is_err());
    data["cases"][0]["summary"] = json!("");
    assert!(run(&data, false).is_err());
}

#[test]
fn adaptive_replay_defers_or_archives_without_consulting_probes() {
    let mut data = fixture();
    data["adaptive_remaining_rounds"] = json!(5);
    assert!(run(&data, false).is_err());
    data["strategy"] = json!("retrieval_window");
    data["cases"][0].as_object_mut().unwrap().remove("summary");
    // No eligible group remains if the only intervening turn is pinned.
    data["cases"][0]["messages"][2]["never_compress"] = json!(true);
    assert_eq!(run(&data, false).unwrap()["cases"][0]["archived"], false);
    data["cases"][0]["messages"][2]["never_compress"] = json!(false);
    data["cases"][0]["messages"][3]["content"] = json!(" background".repeat(150));
    data["adaptive_remaining_rounds"] = json!(0);
    assert!(run(&data, false).is_err());
    data["adaptive_remaining_rounds"] = json!(1);
    let deferred = run(&data, false).unwrap();
    let case = &deferred["cases"][0];
    assert_eq!(case["archived"], false);
    assert_eq!(case["before_sha256"], case["after_sha256"]);
    data["adaptive_remaining_rounds"] = json!(5);
    let report = run(&data, false).unwrap();
    let case = &report["cases"][0];
    assert_eq!(case["archived"], true);
    assert_eq!(case["probes"][0]["after"], "original");
    assert_eq!(case["probes"][1]["after"], "absent");
    assert_eq!(case["probes"][2]["after"], "original");
    data["cases"][0]["probes"].as_array_mut().unwrap().remove(1);
    let changed = run(&data, false).unwrap();
    assert_eq!(changed["cases"][0]["after_sha256"], case["after_sha256"]);
}

#[test]
fn adaptive_replay_relaxes_extra_retention_and_honors_the_recent_floor() {
    let suite = json!({
        "strategy":"retrieval_window","window_tokens":1024,"target_percent":18,
        "adaptive_remaining_rounds":5,
        "cases":[{"id":"pressure","messages":[
            {"id":"first","role":"user","content":" old".repeat(700)},
            {"id":"last","role":"user","content":format!("required\n{}", " recent".repeat(250))}
        ],"probes":[{"message_id":"last","line":"required"}]}]
    });
    let report = run(&suite, false).unwrap();
    let row = &report["cases"][0];
    assert_eq!(row["archived"], true);
    assert!(row["after_tokens"].as_u64().unwrap() > 184);
    assert_eq!(row["probes"][0]["after"], "original");
}

#[test]
fn recovery_uses_query_terms_and_keeps_probe_labels_out_of_the_prompt() {
    let mut data = json!({
        "strategy":"retrieval_window","window_tokens":2048,"target_percent":20,
        "adaptive_remaining_rounds":5,
        "cases":[{"id":"late-question","messages":[
            {"id":"initial","role":"user","content":"Review the pipeline."},
            {"id":"rule","role":"user","content":"The saffron checksum must match."},
            {"id":"verbose","role":"assistant","content":" review".repeat(90)},
            {"id":"notes","role":"user","content":"Continue."},
            {"id":"long","role":"assistant","content":" background".repeat(600)},
            {"id":"final","role":"user","content":"Check the saffron checksum."}
        ],"probes":[{"message_id":"rule","line":"The saffron checksum must match."}]}]
    });
    let result = run(&data, false).unwrap();
    let row = &result["cases"][0];
    assert_eq!(row["recovered_messages"], 2);
    assert!(row["recovered_tokens"].as_u64().unwrap() > 90);
    assert_eq!(row["probes"][0]["after"], "original");
    assert_eq!(row["probes"][0]["archived_original"], true);
    data["cases"][0]["probes"][0] = json!({"message_id":"initial","line":"Review the pipeline."});
    let other = run(&data, false).unwrap();
    assert_eq!(row["after_sha256"], other["cases"][0]["after_sha256"]);
    data["cases"][0]["messages"][5]["content"] = json!("Check the saffron checksums.");
    assert_eq!(
        run(&data, false).unwrap()["cases"][0]["recovered_messages"],
        0
    );
}

#[test]
fn semantic_replay_requires_adaptive_retrieval() {
    let mut suite = fixture();
    suite["strategy"] = json!("retrieval_window");
    suite["semantic_recovery"] = json!(true);
    assert!(run(&suite, false)
        .unwrap_err()
        .contains("adaptive_remaining_rounds"));
}
