//! Read usage sidecars for the server without linking the offline DuckDB adapter.
use super::{threshold_sweep, ThresholdSweepOptions, ThresholdSweepReport, ThresholdSweepRow};
use chrono::{DateTime, NaiveDate, SecondsFormat, Utc};
use serde::Deserialize;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader};
use std::path::Path;

#[derive(Deserialize)]
struct LoggedCall {
    ts: Option<DateTime<Utc>>,
    session_id: Option<String>,
    provider: Option<String>,
    model: Option<String>,
    model_context_epoch: Option<u64>,
    model_context_reset_reason: Option<String>,
    max_context_tokens: Option<u64>,
    input_tokens: Option<u64>,
    cache_read_input_tokens: Option<u64>,
    cache_creation_input_tokens: Option<u64>,
    total_tokens: Option<u64>,
    summary_tokens: Option<u64>,
    context_management_strategy: Option<String>,
    truncation_occurred: Option<bool>,
    budget_limit: Option<u64>,
}

impl LoggedCall {
    fn into_row(self) -> ThresholdSweepRow {
        let billed = self
            .input_tokens
            .unwrap_or_default()
            .saturating_add(self.cache_read_input_tokens.unwrap_or_default())
            .saturating_add(self.cache_creation_input_tokens.unwrap_or_default());
        let total = self.total_tokens.unwrap_or_default();
        ThresholdSweepRow {
            session_id: self.session_id.unwrap_or_default(),
            provider: self.provider.unwrap_or_default(),
            model: self.model.unwrap_or_default(),
            ts: self
                .ts
                .map(|ts| ts.to_rfc3339_opts(SecondsFormat::Nanos, true))
                .unwrap_or_default(),
            epoch: self.model_context_epoch,
            reset_reason: self.model_context_reset_reason,
            window: self.max_context_tokens,
            prompt: if billed > 0 {
                Some(billed)
            } else {
                self.total_tokens
            },
            retrieval_window: self
                .context_management_strategy
                .as_deref()
                .is_some_and(super::excludes_summary_sweep),
            summary: self.summary_tokens.unwrap_or_default(),
            truncation_or_overflow: self.truncation_occurred.unwrap_or(false)
                || self
                    .budget_limit
                    .is_some_and(|limit| limit > 0 && total.max(billed) > limit),
        }
    }
}

fn read_file(
    file: File,
    start: NaiveDate,
    end: NaiveDate,
    rows: &mut Vec<ThresholdSweepRow>,
) -> io::Result<()> {
    let mut reader = BufReader::new(file);
    let mut line = Vec::new();
    let first = rows.len();
    let mut undated = Vec::new();
    loop {
        line.clear();
        if reader.read_until(b'\n', &mut line)? == 0 {
            break;
        }
        // An interrupted append or malformed older line must not discard other calls.
        if let Ok(call) = serde_json::from_slice::<LoggedCall>(&line) {
            match call.ts {
                Some(ts) if (start..=end).contains(&ts.date_naive()) => rows.push(call.into_row()),
                None if call.model_context_epoch.is_some() => undated.push(call.into_row()),
                _ => {}
            }
        }
    }
    // An undated call makes the reset ambiguous only in its own epoch.
    // It must never create a group outside the requested range.
    if !undated.is_empty() {
        fn key(row: &ThresholdSweepRow) -> (&str, &str, &str, Option<u64>) {
            (&row.session_id, &row.provider, &row.model, row.epoch)
        }
        let included: std::collections::HashSet<_> = rows[first..].iter().map(key).collect();
        undated.retain(|row| included.contains(&key(row)));
        rows.extend(undated);
    }
    Ok(())
}

/// Scan root and nested session sidecars over an inclusive UTC date range.
/// Ignore symlinks and sessions removed during the scan.
pub fn scan_session_logs(
    sessions_dir: &Path,
    start: NaiveDate,
    end: NaiveDate,
    opts: &ThresholdSweepOptions,
) -> io::Result<ThresholdSweepReport> {
    let mut rows = Vec::new();
    let mut dirs = vec![(sessions_dir.to_owned(), false)];
    while let Some((dir, in_session)) = dirs.pop() {
        let entries = match fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => return Err(err),
        };
        for entry in entries {
            let entry = entry?;
            let kind = entry.file_type()?;
            if kind.is_dir() && (!in_session || entry.file_name() == "children") {
                dirs.push((entry.path(), !in_session));
            } else if in_session && kind.is_file() && entry.file_name() == "token-usage.jsonl" {
                match File::open(entry.path()) {
                    Ok(file) => read_file(file, start, end, &mut rows)?,
                    Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
                    Err(err) => return Err(err),
                }
            }
        }
    }
    threshold_sweep(rows, opts).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))
}
