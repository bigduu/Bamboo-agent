use super::*;

#[test]
fn assignment_conflicts_span_lines_and_escaped_diagnostic_keys() {
    for label in ["BAMBOO_OBSERVATION", "BAMBOO_ACCEPTANCE"] {
        for other in ["{\"total\"\n:37}", r#"{"\u0074otal":37}"#, "total\n = 37"] {
            for input in [
                format!("{other}\n{label} total=41"),
                format!("{label} total=41\n{other}"),
            ] {
                let result = if label == "BAMBOO_OBSERVATION" {
                    fields::measure(&input)
                } else {
                    fields::acceptance(&input)
                };
                assert!(matches!(result, Err(Problem::Ambiguous)), "{input}");
            }
        }
    }
    assert!(fields::measure("{\"other\"\n:37}\nBAMBOO_OBSERVATION total=41").is_ok());
}

#[test]
fn acceptance_checks_exactly_the_predeclared_population_by_sorted_key() {
    let expected = fields::extract("zone=true\nitems=37\ndepth=41").unwrap();
    let actual = fields::acceptance(
        "start\nBAMBOO_ACCEPTANCE {\"zone\":true,\"depth\":41,\"items\":38}\nend",
    )
    .unwrap();
    assert_eq!(expected.matches(&actual, "inspect"), Ok(0b101));
    assert_eq!(
        expected.matches(&actual, "inspect 0x26"),
        Err("shared_literal")
    );
    assert_eq!(
        expected.matches(&actual, "assert True"),
        Err("shared_literal")
    );

    let check = |record: &str| {
        let actual = fields::acceptance(&format!("BAMBOO_ACCEPTANCE {record}")).unwrap();
        expected.matches(&actual, "inspect")
    };
    assert_eq!(
        check(r#"{"items":37,"zone":true}"#),
        Err("coverage_changed")
    );
    assert_eq!(
        check(r#"{"items":37,"zone":true,"depth":41,"more":1}"#),
        Err("coverage_changed")
    );
    assert_eq!(
        check(r#"{"items":37,"zone":1,"depth":41}"#),
        Err("type_mismatch")
    );
    assert_eq!(check(r#"{"items":37,"zone":true,"depth":41}"#), Ok(0b111));
    let full = (0..32)
        .map(|i| format!("\"v{i}\":{i}"))
        .collect::<Vec<_>>()
        .join(",");
    let json = format!("{{{full}}}");
    let expected = fields::extract(&json).unwrap();
    let actual = fields::acceptance(&format!("BAMBOO_ACCEPTANCE {json}")).unwrap();
    assert_eq!(expected.matches(&actual, "inspect"), Ok(u32::MAX));
}

#[test]
fn acceptance_needs_its_own_unambiguous_channel() {
    let tagged = "BAMBOO_ACCEPTANCE size=41";
    assert!(fields::acceptance(tagged).unwrap().tagged());
    assert!(fields::extract(tagged).is_none());
    for input in [
        "size=41",
        " BAMBOO_ACCEPTANCE size=41",
        "BAMBOO_ACCEPTANCE size=41\nBAMBOO_ACCEPTANCE size=41",
        "BAMBOO_ACCEPTANCE size=41\nBAMBOO_OBSERVATION width=9",
        "BAMBOO_OBSERVATION size=41",
        "size=31\nBAMBOO_ACCEPTANCE size=41",
        "BAMBOO_ACCEPTANCE size=41\n{\"size\":31}",
    ] {
        assert!(fields::acceptance(input).is_err(), "{input:?}");
    }
}

fn forecast() -> Prediction {
    Prediction {
        candidate_id: None,
        claim: Some("Population".into()),
        source: Some(Source::Original),
        expected: "total=41".into(),
        alternative: "total=37".into(),
    }
}

#[test]
fn contract_preflight_rejects_unusable_forecasts_before_launch() {
    for (expected, alternative) in [
        ("ready=true done=false", "ready=false done=true"),
        ("ok = false, other = true", "plain"),
        ("plain", "ready: true; units=41"),
        ("tag=open state=new", "tag=closed state=old"),
        ("count=41", "size=37"),
        ("count=41", "count=false"),
        ("count=41", "count: 41"),
        ("count=41.0", "count=37.0"),
        (r#"{"count":41,"ready":true}"#, "count=37"),
        ("x", "BAMBOO_OBSERVATION ready=true"),
        ("BAMBOO_ACCEPTANCE", "ok"),
        ("damaged\u{fffd}", "ok"),
    ] {
        let p = Prediction {
            expected: expected.into(),
            alternative: alternative.into(),
            ..forecast()
        };
        assert!(p.validate(false).is_ok());
        assert!(
            matches!(p.validate_contract(), Err(ToolError::InvalidArguments(_))),
            "{expected:?} / {alternative:?}"
        );
    }
}

#[test]
fn contract_preflight_preserves_legacy_predictions_and_checks_declared_sources() {
    let mut p = forecast();
    for source in [
        Source::Original,
        Source::Specification,
        Source::IndependentControl,
    ] {
        p.source = Some(source);
        assert!(p.validate_contract().is_ok());
    }
    for source in [Source::Unknown, Source::Candidate] {
        p.source = Some(source);
        assert!(p.validate_contract().is_err());
        let plain = Prediction {
            source: Some(source),
            expected: "open".into(),
            alternative: "closed".into(),
            ..forecast()
        };
        assert!(plain.validate_contract().is_ok());
    }
    for (expected, alternative) in [
        ("count=41", r#"{"count":37}"#),
        ("ready=true", "ready: false"),
        ("state: open", "state: closed"),
        ("tag=ready", "tag=pending"),
        ("https://service?q=1&v=2", "/tmp/n=3"),
        ("notice: see https://service?q=1", "absent"),
    ] {
        let legacy = Prediction {
            candidate_id: None,
            claim: None,
            source: None,
            expected: expected.into(),
            alternative: alternative.into(),
        };
        assert!(legacy.validate_contract().is_ok(), "{expected:?}");
    }
}

#[test]
fn pending_decision_counts_rejected_contracts_without_discharging() {
    let mut ledger = ledger::Ledger::default();
    assert!(ledger.request());
    for p in [
        Prediction {
            expected: "ready=true done=false".into(),
            alternative: "ready=false done=true".into(),
            ..forecast()
        },
        Prediction {
            expected: "ready".into(),
            alternative: "closed".into(),
            source: Some(Source::Unknown),
            ..forecast()
        },
        Prediction {
            source: Some(Source::Candidate),
            ..forecast()
        },
    ] {
        assert!(ledger.admit(Some(&Decision::Predict(p))).is_err());
        assert!(ledger.pending());
    }
    ledger.admit(Some(&Decision::Predict(forecast()))).unwrap();
    assert!(ledger.pending());
    assert_eq!(ledger.summary(None)["decision"]["blocked"], 3);
}

fn receipt(output: &str) -> ExecSessionResult {
    ExecSessionResult {
        behavior: None,
        command_id: Some(1),
        status: "completed",
        exit_code: Some(0),
        output: output.into(),
        output_omitted_bytes: 0,
        error: None,
        session_id: None,
        output_log: None,
        polling: None,
        assumption_request: None,
        assumption_check: None,
        verification: None,
        host_measurements: None,
        candidate_update: None,
        host_observation: None,
    }
}

#[test]
fn only_explicit_complete_records_may_separate_a_measurement_from_logs() {
    let plan = forecast();
    let first =
        receipt("读取中\r\nBAMBOO_OBSERVATION {\"ready\":true,\"total\":41}\r\ncomplete\r\n");
    let second = receipt("input=41\nBAMBOO_OBSERVATION total=37\ncomplete");
    assert_eq!(plan.observe("probe", &first), Check::Expected);
    assert_eq!(plan.observe("probe", &second), Check::Alternative);
    let fields = report(&first).unwrap();
    assert!(fields.tagged());
    assert_eq!(fields.len(), 2);
    let bare = report(&receipt("total=41\nready=true\n")).unwrap();
    assert!(!bare.tagged());
    assert_eq!(fields.same_values(&bare), Some(true));
    assert_eq!(plan.observe("echo 0x29", &first), Check::SharedLiteral);
    assert_eq!(
        plan.observe("probe", &receipt("BAMBOO_OBSERVATION total=88")),
        Check::Neither
    );
    assert!(report(&receipt("diagnostic\ntotal=41")).is_none());
    for source in [None, Some(Source::Candidate), Some(Source::Unknown)] {
        let untrusted = Prediction {
            source,
            ..forecast()
        };
        assert_eq!(
            untrusted.observe("probe", &first),
            Check::Inconclusive {
                reason: Problem::UntrustedSource
            }
        );
    }
}

#[test]
fn duplicate_damaged_or_cross_channel_records_are_never_decisive() {
    let plan = forecast();
    let tag = "BAMBOO_OBSERVATION total=41";
    for other in [
        tag,
        "BAMBOO_OBSERVATION total=37",
        "BAMBOO_OBSERVATION",
        "BAMBOO_OBSERVATION\tbad",
        "  BAMBOO_OBSERVATION total=37",
        "BAMBOO_ACCEPTANCE unrelated=1",
        "total = 41",
        "debug total=37",
        r#"{"total":37}"#,
    ] {
        for output in [format!("{other}\n{tag}"), format!("{tag}\n{other}\n")] {
            let result = receipt(&output);
            assert!(report(&result).is_none(), "{output:?}");
            assert_eq!(
                plan.observe("read", &result),
                Check::Inconclusive {
                    reason: Problem::Ambiguous
                }
            );
        }
    }
    for output in [
        "BAMBOO_OBSERVATION {\"total\":37,\"total\":41}",
        "BAMBOO_OBSERVATION {\"total\":41, \"other\":false} extra",
        "BAMBOO_OBSERVATION total=41\u{fffd}",
        "BAMBOO_OBSERVATION total=41\r",
        "BAMBOO_OBSERVATION total=41\nlog\u{1b}[0m",
        "BAMBOO_OBSERVATION total=41\nbad\u{fffd}",
        "BAMBOO_OBSERVATION\ntotal=41",
        "BAMBOO_OBSERVATION  total=41",
        "INFO BAMBOO_OBSERVATION total=41",
        "BAMBOO_OBSERVATION total:41",
        "BAMBOO_ACCEPTANCE total=41",
    ] {
        let result = receipt(output);
        assert!(report(&result).is_none(), "{output:?}");
        assert!(matches!(
            plan.observe("read", &result),
            Check::Inconclusive { .. }
        ));
    }
}

#[test]
fn diagnostics_distinguish_missing_fields_types_noise_and_limits_without_values() {
    let plan = forecast();
    for (output, reason) in [
        ("BAMBOO_OBSERVATION rows=41", Problem::MissingField),
        ("BAMBOO_OBSERVATION total=true", Problem::TypeMismatch),
        ("BAMBOO_OBSERVATION total=4.1", Problem::InvalidFormat),
        ("read\ntotal=41\n", Problem::MixedOutput),
        ("total=41\ntotal=41", Problem::Ambiguous),
    ] {
        let check = plan.observe("probe", &receipt(output));
        assert_eq!(check, Check::Inconclusive { reason });
        let summary = serde_json::to_string(&check).unwrap();
        assert!(summary.contains("inconclusive") && summary.contains("reason"));
        assert!(!summary.contains("total") && !summary.contains("41"));
    }
    let tag = "\nBAMBOO_OBSERVATION total=41\n";
    let mut output = "x".repeat(32768 - tag.len()) + tag;
    assert_eq!(plan.observe("probe", &receipt(&output)), Check::Expected);
    output.push('x');
    assert_eq!(
        plan.observe("probe", &receipt(&output)),
        Check::Inconclusive {
            reason: Problem::TooLarge
        }
    );
    assert!(report(&receipt(&format!(
        "BAMBOO_OBSERVATION total={}41",
        " ".repeat(4096)
    )))
    .is_none());
}

#[test]
fn partial_failed_and_unfinished_reports_do_not_become_evidence() {
    let plan = forecast();
    let mut result = receipt("reading\nBAMBOO_OBSERVATION total=41");
    result.exit_code = Some(1);
    assert!(report(&result).is_none());
    assert_eq!(
        plan.observe("probe", &result),
        Check::Inconclusive {
            reason: Problem::Unsuccessful
        }
    );
    result.exit_code = Some(0);
    result.output_omitted_bytes = 1;
    assert!(report(&result).is_none());
    assert_eq!(
        plan.observe("probe", &result),
        Check::Inconclusive {
            reason: Problem::Incomplete
        }
    );
    result.output_omitted_bytes = 0;
    result.session_id = Some("active".into());
    assert!(report(&result).is_none());
    assert_eq!(
        plan.observe("probe", &result),
        Check::Inconclusive {
            reason: Problem::Incomplete
        }
    );
}

#[test]
fn host_checks_reject_missing_identity_unsupported_values_and_untrusted_sources() {
    let mut p = forecast();
    p.expected = "host_bytes=47".into();
    p.alternative = "host_bytes=0".into();
    assert!(p.validate_contract().is_err());
    p.candidate_id = Some(0);
    assert!(p.validate_contract().is_err());
    p.candidate_id = Some(1);
    assert!(p.validate_contract().is_ok());
    let r = receipt("host_bytes=47");
    assert_eq!(
        p.observe("cat data", &r),
        Check::Inconclusive {
            reason: Problem::CandidateUnavailable
        }
    );
    p.source = Some(Source::Candidate);
    assert!(p.validate_contract().is_err());
    p.source = Some(Source::Original);
    for (a, b) in [
        ("host_bytes=true", "host_bytes=false"),
        ("host_lines=1", "host_lines=-1"),
        ("host_nonblank=1", "host_nonblank=0"),
        ("other=1", "other=2"),
    ] {
        p.expected = a.into();
        p.alternative = b.into();
        assert!(p.validate_contract().is_err());
    }
    p.expected = "host_json_items=1".into();
    p.alternative = "host_json_items=0".into();
    let dup = super::super::recovery::Profile::read(br#"{"a":1,"a":1}"#, true);
    assert_eq!(
        p.observe_candidate(&r, Some(dup)),
        Check::Inconclusive {
            reason: Problem::UnsupportedMetric
        }
    );
}
