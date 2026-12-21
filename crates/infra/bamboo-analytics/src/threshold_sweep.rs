use crate::{Result, TokenUsageDb};
pub use bamboo_compression::threshold_sweep::*;

impl TokenUsageDb {
    /// Reads all eligible and legacy rows together so exclusions are observable.
    pub fn threshold_sweep(&self, opts: &ThresholdSweepOptions) -> Result<ThresholdSweepReport> {
        let mut stmt = self.conn.prepare(r#"
            WITH calls AS (
                SELECT *, coalesce(input_tokens,0) + coalesce(cache_read_input_tokens,0)
                       + coalesce(cache_creation_input_tokens,0) AS billed_prompt
                FROM token_usage
            )
            SELECT coalesce(session_id::VARCHAR,''), coalesce(ts::VARCHAR,''), coalesce(provider::VARCHAR,''), coalesce(model::VARCHAR,''),
                   try_cast(model_context_epoch AS UBIGINT), model_context_reset_reason::VARCHAR,
                   try_cast(max_context_tokens AS UBIGINT),
                   try_cast(CASE WHEN billed_prompt > 0 THEN billed_prompt WHEN total_tokens > 0 THEN total_tokens END AS UBIGINT),
                   greatest(0, coalesce(summary_tokens,0))::UBIGINT,
                   coalesce(truncation_occurred,false) OR
                       (coalesce(budget_limit,0)>0 AND greatest(coalesce(total_tokens,0),billed_prompt)>budget_limit),
                   coalesce(context_management_strategy::VARCHAR,''), segments_removed
            FROM calls ORDER BY session_id, ts
        "#)?;
        let rows = stmt
            .query_map([], |row| {
                Ok(ThresholdSweepRow {
                    session_id: row.get(0)?,
                    ts: row.get(1)?,
                    provider: row.get(2)?,
                    model: row.get(3)?,
                    epoch: row.get(4)?,
                    reset_reason: row.get(5)?,
                    window: row.get(6)?,
                    prompt: row.get(7)?,
                    summary: row.get(8)?,
                    truncation_or_overflow: row.get(9)?,
                    retrieval_window: excludes_summary_sweep(&row.get::<_, String>(10)?),
                })
            })?
            .collect::<duckdb::Result<Vec<_>>>()?;
        Ok(threshold_sweep(rows, opts)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};
    use std::io::Write;

    fn usage(epoch: u64, round: usize) -> Value {
        json!({"session_id":"s","provider":"p","model":"m","ts":format!("{epoch:04}-{round:04}"),
            "model_context_epoch":epoch, "model_context_reset_reason":if epoch>0 {Some("compression")} else {None},
            "max_context_tokens":100000,"input_tokens":1000,"cache_read_input_tokens":17000+round*1000,
            "summary_tokens":if round==0 {1800} else {0}, "segments_removed":0})
    }

    fn replay(
        rows: impl IntoIterator<Item = Value>,
        opts: &ThresholdSweepOptions,
    ) -> ThresholdSweepReport {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token-usage.jsonl");
        let mut f = std::fs::File::create(&path).unwrap();
        for row in rows {
            writeln!(f, "{row}").unwrap();
        }
        TokenUsageDb::open_glob(path.to_str().unwrap())
            .unwrap()
            .threshold_sweep(opts)
            .unwrap()
    }

    #[test]
    fn measures_explicit_epoch_growth_and_counts_legacy_rows() {
        let mut missing_epoch = usage(0, 9);
        missing_epoch["model_context_epoch"] = Value::Null;
        missing_epoch["segments_removed"] = json!(4);
        let mut missing_window = usage(1, 9);
        missing_window["max_context_tokens"] = json!(0);
        let report = replay(
            [
                usage(0, 0),
                usage(0, 1),
                usage(1, 0),
                usage(1, 2),
                missing_epoch,
                missing_window,
            ],
            &Default::default(),
        );
        let g = &report.groups[0];
        assert_eq!(
            (
                report.excluded.calls_without_epoch,
                report.excluded.rows_without_window
            ),
            (1, 1)
        );
        assert_eq!((g.rounds, g.sessions, g.epochs), (4, 1, 1));
        assert_eq!(g.post_compaction_prompt_tokens, Some(18000.0));
        assert_eq!(g.growth_tokens_per_round, 1500.0);
        assert_eq!(g.observed_trigger_tokens, Some(19500.0));
        assert_eq!(g.summary_tokens_p50, Some(1800.0));
        assert!(matches!(
            g.recommendation,
            Recommendation::InsufficientSample { .. }
        ));
        assert!(g.candidates.is_empty());
    }

    #[test]
    fn curve_has_an_interior_minimum_and_current_cost_is_its_own_baseline() {
        let report = replay(
            (0..4).flat_map(|e| (0..10).map(move |r| usage(e, r))),
            &Default::default(),
        );
        let g = &report.groups[0];
        let Recommendation::Band {
            best_ratio,
            ref band,
            ..
        } = g.recommendation
        else {
            panic!("expected measured band")
        };
        let best = g
            .candidates
            .iter()
            .find(|c| c.trigger_ratio == best_ratio)
            .unwrap();
        assert_eq!(best_ratio, 0.55);
        assert!(
            best.total_prompt_equiv_tokens
                < g.candidates.first().unwrap().total_prompt_equiv_tokens
        );
        assert!(
            best.total_prompt_equiv_tokens < g.candidates.last().unwrap().total_prompt_equiv_tokens
        );
        assert!(band.from_ratio <= best_ratio && band.to_ratio >= best_ratio);
        assert_eq!(
            g.candidates
                .iter()
                .find(|c| c.trigger_ratio == 0.8)
                .unwrap()
                .delta_vs_current_percent,
            0.0
        );
        assert!(best.expected_compaction_seconds.is_none());
    }
    #[test]
    fn repeating_independent_sessions_preserves_the_curve_shape() {
        let dataset = |copies: usize| {
            let mut rows = Vec::new();
            for session in 0..copies {
                for epoch in 0..4 {
                    for round in 0..10 {
                        let mut row = usage(epoch, round);
                        row["session_id"] = json!(format!("session-{session}"));
                        rows.push(row);
                    }
                }
            }
            replay(rows, &Default::default())
        };
        let single = dataset(1);
        let many = dataset(10);
        for (one, ten) in single.groups[0]
            .candidates
            .iter()
            .zip(&many.groups[0].candidates)
        {
            assert!((ten.expected_compactions - 10.0 * one.expected_compactions).abs() < 1e-9);
            assert!(
                (ten.total_prompt_equiv_tokens - 10.0 * one.total_prompt_equiv_tokens).abs() < 1e-8
            );
        }
    }

    #[test]
    fn missing_first_measurement_cannot_be_replaced_by_a_later_call() {
        for field in ["max_context_tokens", "input_tokens", "ts"] {
            let mut rows = Vec::new();
            for epoch in 0..4 {
                for round in 0..10 {
                    let mut row = usage(epoch, round);
                    if epoch > 0 && round == 0 {
                        row[field] = Value::Null;
                        if field == "input_tokens" {
                            row["cache_read_input_tokens"] = Value::Null;
                        }
                    }
                    rows.push(row);
                }
            }
            rows.push(json!({"ts":"trailing"}));
            let report = replay(rows, &Default::default());
            assert_eq!(report.excluded.calls_without_epoch, 1);
            assert_eq!(report.groups[0].post_compaction_prompt_tokens, None);
            assert!(report.groups[0].candidates.is_empty());
        }
    }

    #[test]
    fn missing_interior_prompts_preserve_rounds_and_growth() {
        let rows = (0..4).flat_map(|epoch| {
            (0..10).map(move |round| {
                let mut row = usage(epoch, round);
                if (2..=6).contains(&round) {
                    row["input_tokens"] = Value::Null;
                    row["cache_read_input_tokens"] = Value::Null;
                }
                row
            })
        });
        let report = replay(rows, &Default::default());
        assert_eq!(report.excluded.rows_without_prompt, 20);
        let group = &report.groups[0];
        assert_eq!(group.rounds, 40);
        assert_eq!(group.growth_tokens_per_round, 1000.0);
        assert!(matches!(
            group.recommendation,
            Recommendation::Band {
                best_ratio: 0.55,
                ..
            }
        ));
    }

    #[test]
    fn an_epoch_without_prompt_measurements_still_vetoes_truncation() {
        let mut rows: Vec<_> = (0..4)
            .flat_map(|epoch| (0..10).map(move |round| usage(epoch, round)))
            .collect();
        let mut truncated = usage(4, 0);
        truncated["input_tokens"] = Value::Null;
        truncated["cache_read_input_tokens"] = Value::Null;
        truncated["truncation_occurred"] = json!(true);
        rows.push(truncated);
        let report = replay(rows, &Default::default());
        assert_eq!(report.excluded.rows_without_prompt, 1);
        assert!(matches!(
            report.groups[0].recommendation,
            Recommendation::InsufficientSample {
                reason: "observed truncation or budget overflow"
            }
        ));
    }

    #[test]
    fn retrieval_archives_and_over_budget_provider_usage_do_not_produce_a_band() {
        let rows: Vec<_> = (0..4)
            .flat_map(|e| (0..10).map(move |r| usage(e, r)))
            .collect();
        let mut retrieval = rows.clone();
        for (i, row) in retrieval.iter_mut().enumerate() {
            row["context_management_strategy"] = json!(["retrieval_window", "state_first"][i % 2]);
        }
        let report = replay(retrieval, &Default::default());
        assert_eq!(report.excluded.retrieval_window_calls, 40);
        assert!(report.groups.is_empty());
        let mut overflow = rows;
        overflow[0]["budget_limit"] = json!(17000);
        overflow[0]["total_tokens"] = json!(100);
        let report = replay(overflow, &Default::default());
        assert!(report.groups[0].candidates.is_empty());
    }
}

#[cfg(test)]
#[test]
fn server_jsonl_scan_matches_duckdb_report_on_the_same_session_file() {
    use bamboo_compression::threshold_sweep::jsonl::scan_session_logs;
    use std::io::Write;
    let home = tempfile::tempdir().unwrap();
    let sessions = home.path().join("sessions");
    let child = sessions.join("root/children/child");
    std::fs::create_dir_all(&child).unwrap();
    let mut file = std::fs::File::create(child.join("token-usage.jsonl")).unwrap();
    for epoch in 0..4 {
        for round in 0..10 {
            let mut row = serde_json::json!({"session_id":"child","provider":"p","model":"m",
                "ts":format!("2026-12-01T00:{epoch:02}:{round:02}Z"), "model_context_epoch":epoch,
                "model_context_reset_reason":"compression","max_context_tokens":100000,
                "input_tokens":500,"cache_read_input_tokens":17000+1000*round,"cache_creation_input_tokens":500,
                "cache_write_input_tokens":1000,"summary_tokens":if round==0 {1800} else {0}});
            writeln!(file, "{row}").unwrap();
            if round == 1 {
                let mut archive = row.clone();
                archive["context_management_strategy"] = serde_json::json!("state_first");
                archive["truncation_occurred"] = serde_json::json!(true);
                writeln!(file, "{archive}").unwrap();
            }
            row["model"] = serde_json::json!("undated");
            if epoch > 0 && round == 0 {
                row["ts"] = serde_json::Value::Null;
            }
            writeln!(file, "{row}").unwrap();
        }
    }
    writeln!(
        file,
        r#"{{"session_id":"child","ts":"2026-12-01T12:00:00Z","provider":"p","model":"m"}}"#
    )
    .unwrap();
    drop(file);
    let date = "2026-12-01".parse().unwrap();
    let options = ThresholdSweepOptions::default();
    let server = scan_session_logs(&sessions, date, date, &options).unwrap();
    let offline = TokenUsageDb::open_home(home.path())
        .unwrap()
        .threshold_sweep(&options)
        .unwrap();
    assert!(!server.groups[0].candidates.is_empty());
    assert_eq!(server.excluded.retrieval_window_calls, 4);
    assert_eq!(server.excluded.calls_without_epoch, 1);
    assert_eq!(server.excluded.incomplete_identity, 3);
    assert!(server.groups[1].post_compaction_prompt_tokens.is_none());
    assert!(server.groups[1].candidates.is_empty());
    let tomorrow = date.succ_opt().unwrap();
    let empty = scan_session_logs(&sessions, tomorrow, tomorrow, &options).unwrap();
    assert!(empty.groups.is_empty());
    assert_eq!(
        serde_json::to_value(server).unwrap(),
        serde_json::to_value(offline).unwrap()
    );
}
