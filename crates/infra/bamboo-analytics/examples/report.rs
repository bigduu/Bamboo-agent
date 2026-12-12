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

    let db = if arg.contains('*') {
        TokenUsageDb::open_glob(&arg)
    } else {
        TokenUsageDb::open_home(Path::new(&arg))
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
    let mut opts = ThresholdSweepOptions::default();
    if let Some(ratio) = std::env::args().nth(2) {
        let Ok(parsed) = ratio.parse() else {
            eprintln!("current trigger ratio must be a number");
            return ExitCode::from(2);
        };
        opts.current_trigger_ratio = parsed;
    }
    match db.threshold_sweep(&opts) {
        Ok(report) => {
            println!(
                "current ratio={:.2}  excluded without epoch={} without window={}",
                opts.current_trigger_ratio,
                report.excluded.calls_without_epoch,
                report.excluded.rows_without_window
            );
            for group in report.groups {
                let p0 = group
                    .post_compaction_prompt_tokens
                    .map_or_else(|| "unavailable".to_string(), |p| format!("{p:.0}"));
                print!(
                    "{} {} window={:.0} P0={} growth/round={:.1} observed trigger={:.0} ",
                    group.provider,
                    group.model,
                    group.window_tokens,
                    p0,
                    group.growth_tokens_per_round,
                    group.observed_trigger_tokens
                );
                match group.recommendation {
                    Recommendation::InsufficientSample {reason} => println!("insufficient_sample ({reason})"),
                    Recommendation::Band {best_ratio,best_tokens,band,saving_vs_current_percent} =>
                        println!("best={best_ratio:.2} ({best_tokens} tokens) band={:.2}..{:.2} saving={saving_vs_current_percent:.1}%", band.from_ratio,band.to_ratio),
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

fn truncate(s: &str, max: usize) -> String {
    if s.len() <= max {
        s.to_string()
    } else {
        format!("{}…", &s[..max.saturating_sub(1)])
    }
}
