//! Print a token-usage / prompt-cache report for a bamboo home dir or a glob.
//!
//!   cargo run -p bamboo-analytics --example report -- ~/.bamboo
//!   cargo run -p bamboo-analytics --example report -- '/path/sessions/**/token-usage.jsonl'

use std::path::Path;
use std::process::ExitCode;

use bamboo_analytics::{Recommendation, ThresholdSweepOptions, TokenUsageDb, DEFAULT_TTL_SECONDS};

fn main() -> ExitCode {
    let Some(arg) = std::env::args().nth(1) else {
        eprintln!("usage: report <bamboo_home_dir | jsonl_glob> [current_trigger_ratio]");
        return ExitCode::from(2);
    };

    let db = if Path::new(&arg).is_dir() {
        TokenUsageDb::open_home(Path::new(&arg))
    } else {
        TokenUsageDb::open_glob(&arg)
    };
    let db = match db {
        Ok(db) => db,
        Err(error) => {
            eprintln!("error: {error}");
            return ExitCode::FAILURE;
        }
    };

    println!("== Per-session summary ==");
    println!(
        "{:<28} {:>6} {:>12} {:>12} {:>10} {:>6} {:>14}",
        "session", "calls", "cache_read", "cache_create", "avg_hit", "compac", "savings(tok)"
    );
    match db.session_summary() {
        Ok(rows) => {
            for r in &rows {
                println!(
                    "{:<28} {:>6} {:>12} {:>12} {:>9.1}% {:>6} {:>14.0}",
                    truncate(&r.session_id, 28),
                    r.calls,
                    r.total_cache_read,
                    r.total_cache_creation,
                    r.avg_cached_fraction * 100.0,
                    r.compactions,
                    r.est_savings_vs_uncached,
                );
            }
            if rows.is_empty() {
                println!("(no records)");
            }
        }
        Err(error) => eprintln!("session_summary failed: {error}"),
    }

    println!("\n== Compaction events (cold round after) ==");
    match db.compaction_events() {
        Ok(rows) if !rows.is_empty() => {
            for r in &rows {
                println!(
                    "{}  {}  removed={} read_this={} read_next={} create_next={}",
                    truncate(&r.session_id, 20),
                    r.ts,
                    r.segments_removed,
                    r.cache_read_this_round,
                    r.cache_read_next_round,
                    r.cache_creation_next_round,
                );
            }
        }
        Ok(_) => println!("(none)"),
        Err(error) => eprintln!("compaction_events failed: {error}"),
    }

    println!("\n== Context strategy / epoch cache health ==");
    match db.strategy_epoch_cache_health() {
        Ok(rows) if !rows.is_empty() => {
            for r in &rows {
                let epoch = r
                    .model_context_epoch
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| "unavailable".to_string());
                println!(
                    "{} epoch={} provider={} model={} calls={} prompt={} fresh_input={} output={} cache_read/create/write={}/{}/{} cached={:.1}% prompt_p50/p95/p99={:.0}/{:.0}/{:.0} trunc={} overflow={}",
                    r.strategy,
                    epoch,
                    r.provider,
                    r.model,
                    r.calls,
                    r.prompt_input_tokens,
                    r.fresh_input_tokens,
                    r.output_tokens,
                    r.cache_read_tokens,
                    r.cache_creation_tokens,
                    r.cache_write_tokens,
                    r.cached_fraction * 100.0,
                    r.prompt_tokens_p50,
                    r.prompt_tokens_p95,
                    r.prompt_tokens_p99,
                    r.truncation_calls,
                    r.budget_overflow_calls,
                );
            }
        }
        Ok(_) => println!("(none)"),
        Err(error) => eprintln!("strategy_epoch_cache_health failed: {error}"),
    }

    println!("\n== Explicit context-boundary calls ==");
    match db.context_boundary_calls() {
        Ok(rows) if !rows.is_empty() => {
            for r in &rows {
                println!(
                    "{} epoch={} strategy={} reset={} cache_read_first/next={}/{} cache_create_first/next={}/{} trunc={} overflow={} archive_event={}",
                    truncate(&r.session_id, 20),
                    r.model_context_epoch,
                    r.strategy,
                    r.reset_reason,
                    r.cache_read_tokens,
                    r.next_cache_read_tokens
                        .map(|value| value.to_string())
                        .unwrap_or_else(|| "unavailable".to_string()),
                    r.cache_creation_tokens,
                    r.next_cache_creation_tokens
                        .map(|value| value.to_string())
                        .unwrap_or_else(|| "unavailable".to_string()),
                    r.truncation_occurred,
                    r.budget_overflow,
                    r.latest_retrieval_archive_event_id
                        .as_deref()
                        .unwrap_or("unavailable"),
                );
            }
        }
        Ok(_) => println!("(none)"),
        Err(error) => eprintln!("context_boundary_calls failed: {error}"),
    }

    println!(
        "\n== Pauses > {:.0}s (cache survival across gaps) ==",
        DEFAULT_TTL_SECONDS
    );
    match db.pause_survival(DEFAULT_TTL_SECONDS) {
        Ok(rows) if !rows.is_empty() => {
            for r in &rows {
                let verdict = if r.cache_read_after > 0 {
                    "SURVIVED"
                } else {
                    "COLD"
                };
                println!(
                    "{}  {}  gap={:.0}s  read_after={:>10}  [{}]",
                    truncate(&r.session_id, 20),
                    r.ts,
                    r.gap_seconds,
                    r.cache_read_after,
                    verdict,
                );
            }
        }
        Ok(_) => println!("(no pauses over the TTL)"),
        Err(error) => eprintln!("pause_survival failed: {error}"),
    }

    println!("\n== Compression trigger sweep ==");
    let (opts, source) = match sweep_options(&arg, std::env::args().nth(2)) {
        Ok(options) => options,
        Err(error) => {
            eprintln!("compression policy: {error}");
            return ExitCode::FAILURE;
        }
    };
    println!("Nominal window fractions and steady-state mean prompts. Runtime reserves and partial epochs can change realized costs.");
    if opts.candidate_ratios.is_empty() {
        println!("No default sweep candidate exceeds the configured target ratio.");
        return ExitCode::SUCCESS;
    }
    match db.threshold_sweep(&opts) {
        Ok(report) => {
            println!(
                "current ratio={:.2} ({source})  excluded without epoch={} without window={} without prompt={} incomplete identity={} retrieval archive={}",
                opts.current_trigger_ratio,
                report.excluded.calls_without_epoch,
                report.excluded.rows_without_window, report.excluded.rows_without_prompt, report.excluded.incomplete_identity, report.excluded.retrieval_window_calls
            );
            for group in report.groups {
                let p0 = group
                    .post_compaction_prompt_tokens
                    .map_or_else(|| "unavailable".to_string(), |p| format!("{p:.0}"));
                let peak = group
                    .observed_trigger_tokens
                    .map_or_else(|| "unavailable".to_string(), |p| format!("{p:.0}"));
                print!(
                    "{} {} window={} P0={} growth/round={:.1} observed epoch peak p50={} ",
                    group.provider,
                    group.model,
                    group.window_tokens,
                    p0,
                    group.growth_tokens_per_round,
                    peak
                );
                match group.recommendation {
                    Recommendation::InsufficientSample {reason} => println!("insufficient_sample ({reason})"),
                    Recommendation::Band {best_ratio,best_tokens,band,saving_vs_current_percent} =>
                        println!("best={best_ratio:.2} ({best_tokens} tokens) band={:.2}..{:.2} estimated saving={saving_vs_current_percent:.1}%", band.from_ratio,band.to_ratio),
                }
                if !group.candidates.is_empty() {
                    println!("  ratio   tokens  rounds/epoch  compactions  prompt-equivalent cost  delta vs current");
                }
                for row in group.candidates {
                    println!(
                        "  {:.2} {:>8} {:>13.1} {:>12.2} {:>22.0} {:>16.1}%",
                        row.trigger_ratio,
                        row.trigger_tokens,
                        row.expected_rounds_per_epoch,
                        row.expected_compactions,
                        row.total_prompt_equiv_tokens,
                        row.delta_vs_current_percent
                    );
                }
            }
        }
        Err(error) => {
            eprintln!("threshold sweep failed: {error}");
            return ExitCode::FAILURE;
        }
    }
    ExitCode::SUCCESS
}

/// Select the same section and legacy ratio migration as Bamboo without opening
/// a writable store or running configuration recovery during an offline report.
fn sweep_options(
    input: &str,
    explicit: Option<String>,
) -> Result<(ThresholdSweepOptions, &'static str), Box<dyn std::error::Error>> {
    use bamboo_config::config::ContextManagementConfig;
    use bamboo_config::section_facade::{
        modular_authority_boundary_present, section_layout_is_active,
    };
    use serde::Deserialize;

    #[derive(Default, Deserialize)]
    struct Settings {
        #[serde(default)]
        context_management: ContextManagementConfig,
    }

    let mut opts = ThresholdSweepOptions::default();
    let mut source = "assumed default";
    if Path::new(input).is_dir() {
        let home = Path::new(input);
        let settings: Settings = if modular_authority_boundary_present(home)? {
            if !section_layout_is_active(home)? {
                return Err("configuration layout is incomplete".into());
            }
            source = "core.json";
            let mut core: serde_json::Value =
                serde_json::from_reader(std::fs::File::open(home.join("core.json"))?)?;
            if core.get("schema_version").is_some() && core.get("revision").is_some() {
                core = core["data"].take();
            }
            serde_json::from_value(core)?
        } else {
            match std::fs::File::open(home.join("config.json")) {
                Ok(file) => {
                    source = "config.json";
                    serde_json::from_reader(file)?
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Settings::default(),
                Err(error) => return Err(error.into()),
            }
        };
        opts.current_trigger_ratio =
            (100.0 * settings.context_management.trigger_usage_ratio).floor() / 100.0;
        let target_percent = (100.0 * settings.context_management.target_usage_ratio).floor();
        opts.candidate_ratios
            .retain(|ratio| (ratio * 100.0).floor() > target_percent);
    }
    if let Some(raw) = explicit {
        opts.current_trigger_ratio = raw.parse()?;
        if !(opts.current_trigger_ratio > 0.0 && opts.current_trigger_ratio <= 1.0) {
            return Err("current trigger ratio must be greater than zero and at most one".into());
        }
        source = "explicit";
    }
    Ok((opts, source))
}

fn truncate(s: &str, max: usize) -> String {
    if s.len() <= max {
        s.to_string()
    } else {
        format!("{}…", &s[..max.saturating_sub(1)])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn home_policy_reads_hand_edited_core_after_the_split() {
        let home = tempfile::tempdir().unwrap();
        bamboo_config::ConfigFacade::open_or_migrate(home.path()).unwrap();
        let file = home.path().join("core.json");
        let bytes =
            br#"{"context_management":{"trigger_usage_ratio":0.85,"target_usage_ratio":0.60}}"#;
        std::fs::write(&file, bytes).unwrap();
        let (opts, source) = sweep_options(home.path().to_str().unwrap(), None).unwrap();
        assert_eq!(source, "core.json");
        assert_eq!(opts.current_trigger_ratio, 0.85);
        assert_eq!(std::fs::read(file).unwrap(), bytes);
    }

    #[test]
    fn home_policy_uses_runtime_percent_and_handles_targets_above_the_grid() {
        let home = tempfile::tempdir().unwrap();
        let file = home.path().join("config.json");
        for (trigger, target, expected) in [(0.409, 0.25, 0.40), (1.0, 0.95, 1.0)] {
            let policy = serde_json::json!({"context_management":{
                "trigger_usage_ratio":trigger, "target_usage_ratio":target
            }});
            std::fs::write(&file, policy.to_string()).unwrap();
            let (opts, _) = sweep_options(home.path().to_str().unwrap(), None).unwrap();
            assert_eq!(opts.current_trigger_ratio, expected);
            if target == 0.95 {
                assert!(opts.candidate_ratios.is_empty());
                for invalid in ["1.1", "NaN", "-0.1", "0"] {
                    assert!(
                        sweep_options(home.path().to_str().unwrap(), Some(invalid.into())).is_err()
                    );
                }
            }
        }
    }

    #[test]
    fn home_policy_controls_baseline_and_eligible_candidates() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("config.json");
        let bytes =
            br#"{"context_management":{"trigger_usage_ratio":0.85,"target_usage_ratio":0.60}}"#;
        std::fs::write(&file, bytes).unwrap();
        let (opts, source) = sweep_options(dir.path().to_str().unwrap(), None).unwrap();
        assert_eq!(source, "config.json");
        assert_eq!(opts.current_trigger_ratio, 0.85);
        assert_eq!(opts.candidate_ratios.first(), Some(&0.65));
        assert_eq!(std::fs::read(file).unwrap(), bytes);
    }
}
