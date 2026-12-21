use super::*;

fn probe(scope: &Arc<ExecCommandScope>, cmd: &str, expected: &str) -> Probe {
    Declaration {
        suite: "report".into(),
        source: Source::Original,
        expected: expected.into(),
        candidate_id: None,
    }
    .prepare(scope, Path::new("/test"), cmd)
    .unwrap()
}

fn output(text: &str) -> ExecSessionResult {
    ExecSessionResult {
        behavior: None,
        host_observation: None,
        host_measurements: None,
        candidate_update: None,
        verification: None,
        assumption_check: None,
        assumption_request: None,
        command_id: Some(1),
        session_id: None,
        status: "completed",
        output: text.to_owned(),
        exit_code: Some(0),
        output_omitted_bytes: 0,
        error: None,
        polling: None,
        output_log: None,
    }
}

#[test]
fn truncated_split_or_foreign_deliveries_cannot_promote_a_partial_report() {
    let s = Arc::new(ExecCommandScope::headless("session"));
    let other = Arc::new(ExecCommandScope::headless("session"));
    let mut first = output("checking\nBAMBOO_");
    first.session_id = Some("running".into());
    first.status = "running";
    first.exit_code = None;
    let last = output("ACCEPTANCE n=37\n");
    let p = probe(&s, "read", "n=37");
    assert!(p.receive(&s, &first).is_none());
    assert_eq!(p.receive(&s, &last).unwrap().result, Ok(1));
    assert!(p.receive(&s, &last).is_none());
    let p = probe(&s, "read", "n=37");
    assert!(p.receive(&other, &first).is_none());
    assert!(p.receive(&s, &last).is_none());
    let p = probe(&s, "read", "n=37");
    first.output_omitted_bytes = 1;
    assert!(p.receive(&s, &first).is_none());
    assert_eq!(p.receive(&s, &last).unwrap().result, Err("incomplete"));
    for (text, status) in [
        (
            "BAMBOO_ACCEPTANCE n=37\nBAMBOO_ACCEPTANCE n=37",
            "invalid_report",
        ),
        ("n=37", "invalid_report"),
        ("BAMBOO_ACCEPTANCE other=37", "coverage_changed"),
        ("BAMBOO_ACCEPTANCE n=38", "shared_literal"),
    ] {
        let p = probe(&s, "inspect 38", "n=37");
        assert_eq!(p.receive(&s, &output(text)).unwrap().result, Err(status));
    }
    let p = probe(&s, "inspect", "n=37");
    let mut failure = output("BAMBOO_ACCEPTANCE n=37");
    failure.exit_code = Some(1);
    assert_eq!(p.receive(&s, &failure).unwrap().result, Err("unsuccessful"));
}

#[test]
fn observation_references_do_not_shadow_existing_scalar_syntax_or_cross_scopes() {
    let s = Arc::new(ExecCommandScope::headless("session"));
    for text in ["observation:7", "observation=7", r#"{"observation":7}"#] {
        let mut ledger = Ledger::default();
        let frame = crate::tools::exec_command::recovery::sample_frame();
        let p = probe(&s, "read", text);
        let m = p
            .receive(&s, &output("BAMBOO_ACCEPTANCE observation=7"))
            .unwrap();
        let result = ledger.record(1, m, Some(frame.clone()), Some(&frame));
        assert_eq!(result["outcome"], "passed");
        assert_eq!(result["provenance"], "declared");
        let mut view = json!({});
        ledger.project(Some(&frame), &mut view);
        assert_eq!(view["declared_cases"], "sampled");
    }
    for text in [
        "@observation:7",
        "@observation:+7",
        "@observation:007",
        "@observation:7\na=2",
    ] {
        let d = Declaration {
            suite: "report".into(),
            source: Source::Original,
            expected: text.into(),
            candidate_id: None,
        };
        assert!(d.prepare(&s, Path::new("/test"), "read").is_err());
    }
}

#[tokio::test]
async fn consuming_an_unscoped_chunk_invalidates_the_whole_probe() {
    let scope = Arc::new(ExecCommandScope::headless("session"));
    let shell = super::super::PolledShellState::new().unwrap();
    shell
        .behavior
        .set(probe(&scope, "inspect", "n=37"))
        .unwrap();
    let mut chunk = output("");
    chunk.session_id = Some("running".into());
    scope
        .scope(async { shell.record_behavior(&mut chunk) })
        .await;
    chunk.output = "BAMBOO_ACCEPTANCE n=49".into();
    shell.record_behavior(&mut chunk);
    assert!(shell
        .behavior
        .get()
        .unwrap()
        .receive(&scope, &output("BAMBOO_ACCEPTANCE n=37"))
        .is_none());
}

#[test]
fn comparison_retains_passing_cases_and_refuses_drift() {
    let scope = Arc::new(ExecCommandScope::headless("session"));
    let frame = crate::tools::exec_command::recovery::sample_frame();
    let make = |cmd, expected, actual| {
        probe(&scope, cmd, expected)
            .receive(&scope, &output(actual))
            .unwrap()
    };
    let plan = "a=13\nb=19";
    let mut log = Ledger::default();
    let mut run = |id, cmd, expected, actual| {
        log.record(
            id,
            make(cmd, expected, actual),
            Some(frame.clone()),
            Some(&frame),
        )
    };
    let partial = r#"BAMBOO_ACCEPTANCE {"b":19,"a":22}"#;
    let good = r#"BAMBOO_ACCEPTANCE {"a":13,"b":19}"#;
    assert_eq!(run(1, "read", plan, partial)["outcome"], "failed");
    assert_eq!(run(2, "read", plan, good)["outcome"], "passed");
    assert_eq!(
        run(3, "read", "b=19", "BAMBOO_ACCEPTANCE b=19")["reason"],
        "coverage_changed"
    );
    assert_eq!(
        run(4, "read", "a=22\nb=19", partial)["reason"],
        "reference_changed"
    );
    assert_eq!(run(5, "change", plan, partial)["reason"], "probe_changed");
    for id in 6..=7 {
        let v = run(id, "read", plan, partial);
        assert_eq!(v["outcome"], "regressed");
        assert_eq!(v["regressed"], 1);
    }
    assert_eq!(run(8, "read", plan, good)["outcome"], "passed");
    let unbound = log.record(9, make("read", plan, good), None, Some(&frame));
    assert_eq!(unbound["reason"], "unstable_snapshot");
    for id in 10..=33 {
        log.record(
            id,
            make("read", plan, good),
            Some(frame.clone()),
            Some(&frame),
        );
    }
    let mut view = json!({});
    log.project(Some(&frame), &mut view);
    assert_eq!(view["behavior_total"], 33);
    assert_eq!(view["declared_cases"], "needs_review");
    assert_eq!(view["behavior"][0]["outcome"], "passed");
    assert_eq!(view["behavior"][0]["command_id"], 32);
    assert_eq!(view["behavior"].as_array().unwrap().len(), 1);
    assert_eq!(view["behavior"][0]["binding"], "same_snapshot");
    assert!(!view.to_string().contains("a=13"));
    let summary = log.summary(None);
    assert_eq!(summary["overflow"], 1);
    assert_eq!(summary["checks"][6]["outcome"], "regressed");
    assert_eq!(summary["checks"][6]["superseded_by"], 8);
    assert_eq!(summary["checks"].as_array().unwrap().len(), LIMIT);
    assert_eq!(summary["checks"][0]["binding"], "unavailable");
    assert!(!summary.to_string().contains("a=13"));
}

#[test]
fn unrelated_samples_cannot_settle_a_different_failed_condition() {
    let scope = Arc::new(ExecCommandScope::headless("session"));
    let frame = crate::tools::exec_command::recovery::sample_frame();
    let command = |name: &str, expected: &str, actual: &str| {
        let declaration = Declaration {
            suite: name.to_owned(),
            source: Source::IndependentControl,
            expected: expected.to_owned(),
            candidate_id: None,
        };
        declaration
            .prepare(&scope, Path::new("/test"), "inspect")
            .unwrap()
            .receive(&scope, &output(actual))
            .unwrap()
    };
    let mut ledger = Ledger::default();
    let actual = "BAMBOO_ACCEPTANCE b=3";
    let both = "a=2\nb=3";
    let matched = "BAMBOO_ACCEPTANCE {\"b\":3,\"a\":2}";
    let mismatch = "BAMBOO_ACCEPTANCE {\"b\":3,\"a\":4}";
    let run = |ledger: &mut Ledger, id, suite: &str, expected: &str, actual: &str| {
        ledger.record(
            id,
            command(suite, expected, actual),
            Some(frame.clone()),
            Some(&frame),
        )
    };
    assert!(!ledger.has_checks());
    let first = run(&mut ledger, 1, "both", both, matched);
    assert!(ledger.has_checks());
    assert_eq!(first["expected_origin"], "declared_literal");
    assert_eq!(first["measurement"], "command_report");
    assert_eq!(first["matched_mask"], 3);
    assert_eq!(ledger.obligations(Some(&frame)), [Condition::Declared]);

    let failed = run(&mut ledger, 2, "both", both, mismatch);
    assert_eq!(failed["outcome"], "regressed");
    assert_eq!(failed["matched_mask"], 2);
    assert_eq!(failed["regressed_mask"], 1);
    assert_eq!(failed["baseline_command_id"], 1);
    assert_eq!(
        run(&mut ledger, 3, "other", "b=3", actual)["outcome"],
        "passed"
    );
    assert_eq!(
        run(&mut ledger, 4, "both", "b=3", actual)["reason"],
        "coverage_changed"
    );
    assert_eq!(ledger.declared_cases(Some(&frame)), "needs_review");
    assert_eq!(
        ledger.obligations(Some(&frame)),
        [Condition::Contradicted, Condition::Declared]
    );
    assert_eq!(
        ledger.obligations(None),
        [Condition::Expired, Condition::Stale]
    );
    assert!(!ledger.all_current(&frame));

    assert_eq!(
        run(&mut ledger, 5, "both", both, matched)["outcome"],
        "passed"
    );
    assert_eq!(
        ledger.obligations(Some(&frame)),
        [Condition::Declared, Condition::Declared]
    );
    assert_eq!(ledger.declared_cases(Some(&frame)), "sampled");
    assert!(ledger.all_current(&frame));
    let mut view = json!({});
    ledger.project(Some(&frame), &mut view);
    assert_eq!(view["behavior"][0]["command_id"], 5);
    assert_eq!(view["behavior"].as_array().unwrap().len(), 2);
    assert_eq!(
        ledger.summary(Some(&frame))["checks"][1]["superseded_by"],
        5
    );
    assert_eq!(
        ledger.summary(Some(&frame))["checks"][1]["outcome"],
        "regressed"
    );
}
