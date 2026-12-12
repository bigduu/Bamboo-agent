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
use tokio::sync::{Mutex, RwLock};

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

// The config floors ratio * 100. The nearest f64 for 29%, 57% or 58%
// falls just below its own boundary when multiplied back.
fn ratio_for_percent(percent: u8) -> f64 {
    let percent = f64::from(percent);
    let ratio = percent / 100.0;
    if ratio * 100.0 < percent {
        ratio.next_up()
    } else {
        ratio
    }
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
    entries: RwLock<VecDeque<Entry>>,
    scan: Arc<Mutex<()>>,
}

impl SweepCache {
    async fn cached_response(&self, key: &ScanKey) -> Option<HttpResponse> {
        let (scanned_at, report) = self
            .entries
            .read()
            .await
            .iter()
            .find(|entry| entry.expires > Instant::now() && entry.key == *key)
            .map(|entry| (entry.scanned_at, Arc::clone(&entry.report)))?;
        Some(response(key.range, scanned_at, true, &report))
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Response<'a> {
    scanned_at: DateTime<Utc>,
    cached: bool,
    local_usage_logging_enabled: bool,
    range: DateRange,
    #[serde(flatten)]
    report: &'a ThresholdSweepReport,
}

fn response(
    range: DateRange,
    scanned_at: DateTime<Utc>,
    cached: bool,
    report: &ThresholdSweepReport,
) -> HttpResponse {
    HttpResponse::Ok().json(Response {
        scanned_at,
        cached,
        range,
        report,
        local_usage_logging_enabled: bamboo_engine::token_usage_log::COLLECTION_ENABLED,
    })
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
    ratios = ratios
        .into_iter()
        .filter_map(|r| {
            let percent = (r * 100.0).floor() as u8;
            (percent > target_percent).then_some(ratio_for_percent(percent))
        })
        .collect();
    ratios.sort_by(f64::total_cmp);
    ratios.dedup();
    let key = ScanKey {
        range,
        ratios,
        trigger_percent,
        target_percent,
    };

    let cache = &state.compression_sweep_cache;
    if let Some(hit) = cache.cached_response(&key).await {
        return hit;
    }
    let gate = cache.scan.clone().lock_owned().await;
    if let Some(hit) = cache.cached_response(&key).await {
        return hit;
    }
    let sessions = state.app_data_dir.join("sessions");
    let result = tokio::task::spawn_blocking(move || {
        let _gate = gate;
        let current_trigger_ratio = ratio_for_percent(key.trigger_percent);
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
        let mut entries = state.compression_sweep_cache.entries.blocking_write();
        let now = Instant::now();
        entries.retain(|entry| entry.expires > now);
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
        Ok(Ok((scanned_at, report))) => response(range, scanned_at, false, &report),
        Ok(Err(err)) => super::internal_error(err),
        Err(err) => super::internal_error(err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn effective_percent_survives_a_config_round_trip() {
        for percent in 1..=100 {
            let encoded = serde_json::to_string(&ratio_for_percent(percent)).unwrap();
            let decoded: f64 = serde_json::from_str(&encoded).unwrap();
            assert_eq!((decoded * 100.0).floor() as u8, percent, "{encoded}");
        }
    }

    #[actix_web::test]
    async fn cached_requests_finish_while_an_unrelated_scan_owns_the_gate() {
        let home = tempfile::tempdir().unwrap();
        let state = web::Data::new(AppState::new(home.path().to_owned()).await.unwrap());
        let query = || {
            web::Query(SweepQuery {
                start_date: None,
                end_date: None,
                candidates: None,
            })
        };
        assert!(compression_threshold_sweep(state.clone(), query())
            .await
            .status()
            .is_success());
        let _other_scan = state.compression_sweep_cache.scan.lock().await;
        let hit = tokio::time::timeout(
            Duration::from_secs(2),
            compression_threshold_sweep(state.clone(), query()),
        )
        .await
        .unwrap();
        assert!(hit.status().is_success());
    }
}
