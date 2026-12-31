//! Parsing shared by ledger tools and HTTP handlers. Callers decide how to
//! report validation failures, authorize projects and reconcile schedules.

use super::{LedgerScope, RecordKind, RecordStatus, RecordTime};
use crate::TaskPriority;
use chrono::{DateTime, NaiveDate, Utc};

pub fn parse_datetime(raw: &str, field: &str) -> Result<DateTime<Utc>, String> {
    let trimmed = raw.trim();
    if let Ok(timestamp) = DateTime::parse_from_rfc3339(trimmed) {
        return Ok(timestamp.with_timezone(&Utc));
    }
    NaiveDate::parse_from_str(trimmed, "%Y-%m-%d")
        .ok()
        .and_then(|date| date.and_hms_opt(0, 0, 0))
        .map(|midnight| midnight.and_utc())
        .ok_or_else(|| {
            format!("{field} must be RFC3339 (e.g. 2026-07-20T09:00:00Z) or YYYY-MM-DD, got: {raw}")
        })
}

pub fn parse_priority(raw: &str) -> Result<TaskPriority, String> {
    serde_json::from_value(serde_json::Value::String(raw.trim().to_ascii_lowercase()))
        .map_err(|_| format!("priority must be one of low|medium|high|critical, got: {raw}"))
}

pub fn parse_kind(raw: &str) -> Result<RecordKind, String> {
    RecordKind::parse(raw).ok_or_else(|| "kind cannot be empty".into())
}

pub fn parse_status(raw: &str) -> Result<RecordStatus, String> {
    RecordStatus::parse(raw).ok_or_else(|| {
        format!("status must be one of open|in_progress|blocked|done|cancelled|expired, got: {raw}")
    })
}

pub fn parse_scope(raw: &str) -> Result<LedgerScope, String> {
    LedgerScope::parse(raw).ok_or_else(|| format!("scope must be global or project, got: {raw}"))
}

impl RecordTime {
    /// Omitted fields keep their values. An explicit empty reminder list clears it.
    pub fn apply_input(
        &mut self,
        due_at: Option<&str>,
        starts_at: Option<&str>,
        ends_at: Option<&str>,
        remind_at: Option<&[String]>,
    ) -> Result<(), String> {
        for (slot, raw, field) in [
            (&mut self.due_at, due_at, "due_at"),
            (&mut self.starts_at, starts_at, "starts_at"),
            (&mut self.ends_at, ends_at, "ends_at"),
        ] {
            if let Some(raw) = raw {
                *slot = Some(parse_datetime(raw, field)?);
            }
        }
        if let Some(times) = remind_at {
            self.remind_at = times
                .iter()
                .map(|raw| parse_datetime(raw, "remind_at"))
                .collect::<Result<_, _>>()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn time_input_keeps_absent_fields_and_does_not_publish_partial_reminders() {
        let mut time = RecordTime::default();
        time.apply_input(
            Some(" 2024-02-29 "),
            None,
            None,
            Some(&["2024-02-29T08:00:00+08:00".into()]),
        )
        .unwrap();
        assert_eq!(time.due_at, time.remind_at.first().copied());
        let previous = time.clone();
        let err = time
            .apply_input(
                None,
                None,
                None,
                Some(&["2025-03-01".into(), "2025-02-29".into()]),
            )
            .unwrap_err();
        assert!(err.starts_with("remind_at must be RFC3339"));
        assert_eq!(time, previous);
        time.apply_input(None, None, None, Some(&[])).unwrap();
        assert!(time.remind_at.is_empty());
        assert_eq!(time.due_at, previous.due_at);
    }
}
