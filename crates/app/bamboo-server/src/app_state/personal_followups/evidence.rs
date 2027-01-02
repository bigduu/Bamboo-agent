//! Bounded facts for a read-only personal check. Notifications invalidate a
//! previous observation; neither their payload nor a user-supplied ticket ID
//! grants access. Re-read the current source on each check.
use super::Source;
use bamboo_agent_core::AgentEvent;
use bamboo_domain::{session::task::TaskPriority, LedgerRecord, LedgerScope, RecordKind};
use bamboo_engine::{auto_dream::extraction_sources_are_secret_safe, events::ChangeEvent};
use bamboo_memory::ledger_store::{LedgerStore, RecordFilter};
use chrono::{DateTime, Duration, Utc};
use serde_json::{json, Value};

const MAX_ITEMS: usize = 16;
const MAX_BYTES: usize = 8 * 1024;

pub(super) fn changed(event: &ChangeEvent) -> bool {
    matches!(&event.event, AgentEvent::LedgerRecordChanged { change }
        if change.scope == LedgerScope::Global && change.project_key.is_none())
}

pub(super) async fn observe(
    ledger: &LedgerStore,
    source: &Source,
    now: DateTime<Utc>,
) -> Result<Value, ()> {
    match source {
        Source::Agenda => {
            let records = ledger
                .list_records(LedgerScope::Global, None, &RecordFilter::default())
                .await
                .map_err(|_| ())?;
            Ok(agenda(records.iter().map(|doc| &doc.record), now))
        }
        Source::Ticket { .. } => Err(()),
        // Inbox evidence is supplied through the authenticated owner path.
        Source::Inbox => Err(()),
    }
}

/// Check a pair together before clipping. A label and its credential can be
/// split between the two fields. Never inspect an unbounded log or document.
fn labels(title: &str, detail: Option<&str>) -> (String, Option<String>, bool) {
    let mut shortened = false;
    let mut clip = |text: &str| {
        let mut chars = text.trim().chars();
        let mut short: String = chars.by_ref().take(120).collect();
        if chars.next().is_some() {
            short.push('…');
            shortened = true;
        }
        short
    };
    let pair = [title, detail.unwrap_or_default()];
    if pair.iter().any(|s| s.len() > 2048) || !extraction_sources_are_secret_safe(&pair) {
        return (
            "[redacted]".into(),
            detail.map(|_| "[redacted]".into()),
            true,
        );
    }
    (clip(title), detail.map(clip), shortened)
}

fn agenda<'a>(records: impl Iterator<Item = &'a LedgerRecord>, now: DateTime<Utc>) -> Value {
    let mut records: Vec<_> = records
        .filter(|record| {
            record.scope == LedgerScope::Global
                && record.project_key.is_none()
                && !record.is_suggestion()
                && !record.status.is_terminal()
        })
        .collect();
    // Match Ledger's rolling 24-hour horizon. Bring waiting commitments
    // forward ahead of distant plans. Never order ties by write time.
    records.sort_unstable_by_key(|&record| {
        let at = record.agenda_at(now);
        let waiting = record.relations.waiting_for.is_some();
        let bucket = match at {
            Some(at) if at - now < Duration::hours(24) => 0,
            _ if waiting => 1,
            Some(_) => 2,
            None => 3,
        };
        let priority = match record.priority {
            TaskPriority::Critical => 0,
            TaskPriority::High => 1,
            TaskPriority::Medium => 2,
            TaskPriority::Low => 3,
        };
        (bucket, at, !waiting, priority, record.id.as_str())
    });
    let total = records.len();
    // Reserve the longest possible header and charge the encoded JSON size,
    // including escaping and separators, without splitting a record.
    let mut result = json!({
        "kind":"agenda", "scope":"global", "items":[], "total":total,
        "omitted_count":total, "truncated":false
    });
    let mut remaining = MAX_BYTES - result.to_string().len();
    let mut items = Vec::new();
    let mut partial = false;
    for record in records.into_iter().take(MAX_ITEMS) {
        let (title, waiting, shortened) =
            labels(&record.title, record.relations.waiting_for.as_deref());
        let deadline = record.time.due_at.or(record.time.starts_at);
        let item = json!({
            "title":title, "waiting_for":waiting,
            "kind":match &record.kind {
                RecordKind::Custom(_) => "custom",
                kind => kind.as_str(),
            },
            "status":record.status, "priority":record.priority,
            "due_at":record.time.due_at, "starts_at":record.time.starts_at, "ends_at":record.time.ends_at,
            "next_reminder_at":record.time.remind_at.iter().filter(|at| **at >= now).min(),
            "recurring":record.time.recurrence.is_some(),
            "due_soon":deadline.is_some_and(|at| at >= now && at - now < Duration::hours(24)),
            "overdue":record.is_overdue_at(now)
        });
        let bytes = item.to_string().len() + usize::from(!items.is_empty());
        if bytes > remaining {
            break;
        }
        remaining -= bytes;
        items.push(item);
        partial |= shortened;
    }
    result["omitted_count"] = json!(total - items.len());
    result["truncated"] = json!(partial || items.len() < total);
    result["items"] = Value::Array(items);
    result
}

/// A clock crossing a deadline is also a change, even if no record is
/// written. Keep the model's earlier check when it proposed one.
pub(super) fn next_check(facts: &Value, now: DateTime<Utc>, requested: u32) -> u32 {
    let items = facts["items"].as_array().into_iter().flatten();
    items
        .chain(std::iter::once(facts))
        .flat_map(|item| {
            ["due_at", "starts_at", "expected_completion_at"]
                .into_iter()
                .filter_map(move |field| item[field].as_str()?.parse::<DateTime<Utc>>().ok())
        })
        .flat_map(|at| {
            [24, 1, 0]
                .into_iter()
                .filter_map(move |hours| at.checked_sub_signed(Duration::hours(hours)))
        })
        .filter(|at| *at > now)
        .map(|at| ((at - now).num_seconds() / 60 + 1).min(i64::from(requested)) as u32)
        .min()
        .unwrap_or(requested)
}

#[cfg(test)]
mod tests;
