use crate::app_state::AppState;
use actix_web::{web, HttpResponse};
use bamboo_compression::threshold_sweep::{
    jsonl::scan_session_logs, Recommendation, ThresholdSweepOptions, ThresholdSweepReport,
};
use chrono::{DateTime, Days, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use std::{
    collections::VecDeque,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SweepQuery {
    start_date: Option<NaiveDate>,
    end_date: Option<NaiveDate>,
    candidates: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct DateRange {
    start_date: NaiveDate,
    end_date: NaiveDate,
}

impl SweepQuery {
    fn range(&self) -> Result<DateRange, &'static str> {
        let end_date = self.end_date.unwrap_or_else(|| Utc::now().date_naive());
        let start_date = self.start_date.unwrap_or_else(|| {
            end_date
                .checked_sub_days(Days::new(6))
                .unwrap_or(NaiveDate::MIN)
        });
        if end_date < start_date {
            return Err("startDate must be on or before endDate");
        }
        Ok(DateRange {
            start_date,
            end_date,
        })
    }

    fn ratios(&self) -> Result<Vec<f64>, &'static str> {
        let Some(raw) = &self.candidates else {
            return Ok(ThresholdSweepOptions::default().candidate_ratios);
        };
        let mut ratios = Vec::new();
        for value in raw.split(',') {
            if ratios.len() == 20 {
                return Err("specify at most 20 candidate ratios");
            }
            let ratio = value
                .trim()
                .parse::<f64>()
                .ok()
                .filter(|r| *r > 0.0 && *r <= 1.0)
                .ok_or("candidate ratios must be greater than zero and at most one")?;
            ratios.push(ratio);
        }
        ratios.sort_by(f64::total_cmp);
        ratios.dedup();
        Ok(ratios)
    }
}

#[derive(PartialEq)]
struct ScanKey {
    range: DateRange,
    ratios: Vec<f64>,
    trigger_percent: u8,
    target_percent: u8,
}

struct Entry {
    key: ScanKey,
    expires: Instant,
    scanned_at: DateTime<Utc>,
    report: Arc<ThresholdSweepReport>,
}

/// Per-Host cache. The worker owns the scan lock through insertion, even if
/// the initiating HTTP client disconnects.
#[derive(Default)]
pub(crate) struct SweepCache {
    entries: Arc<Mutex<VecDeque<Entry>>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Response<'a> {
    scanned_at: DateTime<Utc>,
    cached: bool,
    range: DateRange,
    #[serde(flatten)]
    report: &'a ThresholdSweepReport,
}

pub async fn compression_threshold_sweep(
    state: web::Data<AppState>,
    query: web::Query<SweepQuery>,
) -> HttpResponse {
    let bad_request = |reason| {
        HttpResponse::BadRequest().json(serde_json::json!({
            "error": crate::error::error_value(reason),
        }))
    };
    let range = match query.range() {
        Ok(range) => range,
        Err(reason) => return bad_request(reason),
    };
    let mut ratios = match query.ratios() {
        Ok(ratios) => ratios,
        Err(reason) => return bad_request(reason),
    };
    let (trigger_percent, target_percent) = {
        let config = state.config.read().await;
        let policy = &config.context_management;
        (
            (policy.trigger_usage_ratio * 100.0).floor() as u8,
            (policy.target_usage_ratio * 100.0).floor() as u8,
        )
    };
    ratios.retain(|ratio| (ratio * 100.0).floor() > f64::from(target_percent));
    let key = ScanKey {
        range,
        ratios,
        trigger_percent,
        target_percent,
    };

    let mut entries = state
        .compression_sweep_cache
        .entries
        .clone()
        .lock_owned()
        .await;
    let now = Instant::now();
    entries.retain(|item| item.expires > now);
    if let Some(entry) = entries.iter().find(|e| e.key == key) {
        let scanned_at = entry.scanned_at;
        let report = Arc::clone(&entry.report);
        drop(entries);
        return HttpResponse::Ok().json(Response {
            scanned_at,
            cached: true,
            range,
            report: &report,
        });
    }
    let sessions = state.app_data_dir.join("sessions");
    let result = tokio::task::spawn_blocking(move || {
        let current_trigger_ratio = f64::from(key.trigger_percent) / 100.0;
        let no_candidates = key.ratios.is_empty();
        let opts = ThresholdSweepOptions {
            candidate_ratios: if no_candidates {
                vec![current_trigger_ratio]
            } else {
                key.ratios.clone()
            },
            current_trigger_ratio,
            assumed_compaction_seconds: None,
        };
        let mut report = scan_session_logs(&sessions, range.start_date, range.end_date, &opts)?;
        if no_candidates {
            for group in &mut report.groups {
                group.candidates.clear();
                if matches!(group.recommendation, Recommendation::Band { .. }) {
                    group.recommendation = Recommendation::InsufficientSample {
                        reason: "no candidate exceeds the configured target ratio",
                    };
                }
            }
        }
        let scanned_at = Utc::now();
        let report = Arc::new(report);
        if entries.len() == 16 {
            entries.pop_front();
        }
        entries.push_back(Entry {
            key,
            expires: Instant::now() + Duration::from_secs(300),
            scanned_at,
            report: Arc::clone(&report),
        });
        Ok::<_, std::io::Error>((scanned_at, report))
    })
    .await;
    match result {
        Ok(Ok((scanned_at, report))) => HttpResponse::Ok().json(Response {
            scanned_at,
            cached: false,
            range,
            report: &report,
        }),
        Ok(Err(err)) => super::internal_error(err),
        Err(err) => super::internal_error(err),
    }
}
