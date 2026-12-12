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
            SELECT session_id::VARCHAR, ts::VARCHAR, provider::VARCHAR, model::VARCHAR,
                   try_cast(model_context_epoch AS UBIGINT), model_context_reset_reason::VARCHAR,
                   try_cast(max_context_tokens AS UBIGINT),
                   greatest(0, CASE WHEN billed_prompt > 0 THEN billed_prompt ELSE coalesce(total_tokens,0) END)::UBIGINT,
                   greatest(0, coalesce(summary_tokens,0))::UBIGINT,
                   coalesce(truncation_occurred,false) OR
                       (coalesce(budget_limit,0)>0 AND coalesce(total_tokens,0)>budget_limit),
                   segments_removed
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
        assert_eq!(g.observed_trigger_tokens, 19500.0);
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
}
