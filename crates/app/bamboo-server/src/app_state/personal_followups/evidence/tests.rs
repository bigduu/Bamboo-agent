use super::*;
use bamboo_domain::{LedgerRecordChange, LedgerRecordChangeKind, RecordActor, RecordStatus};

fn anchor() -> DateTime<Utc> {
    "2026-12-28T06:00:00Z".parse().unwrap()
}

fn item(name: &str) -> LedgerRecord {
    LedgerRecord::new(name, RecordKind::Todo, name)
}

#[test]
fn only_global_ledger_changes_signal_a_refresh() {
    let mut event = ChangeEvent {
        seq: 1,
        ts: anchor(),
        session_id: None,
        event: AgentEvent::SessionHistoryCommitted {
            session_id: "other".into(),
        },
    };
    assert!(!changed(&event));
    for (scope, project_key, refresh) in [
        (LedgerScope::Global, None, true),
        (LedgerScope::Global, Some("mixed".into()), false),
        (LedgerScope::Project, Some("project".into()), false),
    ] {
        event.event = AgentEvent::LedgerRecordChanged {
            change: LedgerRecordChange {
                record_id: "record".into(),
                revision: anchor(),
                kind: LedgerRecordChangeKind::Cancelled,
                scope,
                project_key,
            },
        };
        assert_eq!(changed(&event), refresh);
    }
}

#[test]
fn deadlines_cross_stable_thresholds_independently_of_reminders() {
    let due = anchor();
    let mut task = item("task");
    task.time.due_at = Some(due);
    task.time.remind_at = vec![due - Duration::hours(30)];
    let read = |now| agenda(std::iter::once(&task), now);
    let before = read(due - Duration::hours(24));
    assert_eq!(before["items"][0]["due_soon"], false);
    let soon = read(due - Duration::hours(23));
    assert_eq!(soon, read(due - Duration::minutes(1)));
    assert_eq!(soon["items"][0]["due_soon"], true);
    assert_eq!(soon["items"][0]["overdue"], false);
    assert_eq!(soon["items"][0]["due_at"], "2026-12-28T06:00:00Z");
    assert_eq!(read(due)["items"][0]["overdue"], false);
    assert_eq!(
        read(due + Duration::seconds(1))["items"][0]["overdue"],
        true
    );
    task.time.due_at = None;
    let past_alert = agenda(std::iter::once(&task), due);
    assert_eq!(past_alert["items"][0]["overdue"], false);
    assert_eq!(past_alert["items"][0]["due_soon"], false);
}

#[test]
fn only_confirmed_personal_items_are_ranked_before_capping_the_result() {
    let mut soon = item("soon");
    soon.time.starts_at = Some(anchor() + Duration::hours(1));
    let mut waiting = item("waiting");
    waiting.relations.waiting_for = Some("Jules".into());
    let mut later = item("later");
    later.time.due_at = Some(anchor() + Duration::days(3));
    let mut project = item("private");
    project.scope = LedgerScope::Project;
    let mut mixed = item("private");
    mixed.project_key = Some("private".into());
    let mut closed = item("private");
    closed.status = RecordStatus::Done;
    let mut suggestion = item("private");
    suggestion.source.created_by = RecordActor::Extractor;
    suggestion.tags.push("suggested".into());
    let mut rows = vec![project, mixed, closed, suggestion, later, waiting, soon];
    rows.extend((0..20).map(|i| item(&format!("other-{i:02}"))));
    let page = agenda(rows.iter(), anchor());
    assert_eq!(page, agenda(rows.iter().rev(), anchor()));
    assert_eq!(page["items"][0]["title"], "soon");
    assert_eq!(page["items"][1]["waiting_for"], "Jules");
    assert_eq!(page["items"][2]["title"], "later");
    assert_eq!(page["total"], 23);
    assert_eq!(page["items"].as_array().unwrap().len(), MAX_ITEMS);
    assert_eq!(page["omitted_count"], 23 - MAX_ITEMS);
    assert_eq!(page["truncated"], true);
    assert!(!page.to_string().contains("private"));
}

#[test]
fn limit_encoded_bytes_and_check_credentials_before_clipping() {
    let rows: Vec<_> = (0..MAX_ITEMS)
        .map(|i| {
            let mut row = item(&format!("row-{i}"));
            row.title = "会议".repeat(70);
            row.relations.waiting_for = Some("日程".repeat(70));
            row
        })
        .collect();
    let page = agenda(rows.iter(), anchor());
    let returned = page["items"].as_array().unwrap().len();
    assert!((1..MAX_ITEMS).contains(&returned));
    assert_eq!(page["omitted_count"], MAX_ITEMS - returned);
    assert!(page.to_string().len() <= MAX_BYTES);
    let clipped = agenda(rows.iter().take(1), anchor());
    assert_eq!(clipped["truncated"], true);
    assert_eq!(clipped["omitted_count"], 0);
    assert_eq!(
        labels("Password", Some("reset to hunter2")).1.as_deref(),
        Some("[redacted]")
    );
    assert_eq!(labels(&"a".repeat(2049), None).0, "[redacted]");
}

#[tokio::test]
async fn reads_only_global_headers_and_never_uses_a_session_as_inbox() {
    let root = tempfile::tempdir().unwrap();
    let ledger = LedgerStore::new(root.path());
    let mut task = item("visible");
    task.source.excerpt = Some("private source".into());
    task.tags = vec!["private tag".into()];
    ledger
        .write_record(task, Some("private body".into()))
        .await
        .unwrap();
    let mut project = item("private");
    project.scope = LedgerScope::Project;
    project.project_key = Some("project".into());
    ledger.write_record(project, None).await.unwrap();
    let page = observe(&ledger, &Source::Agenda, anchor()).await.unwrap();
    assert_eq!(page["total"], 1);
    assert_eq!(page["items"][0]["title"], "visible");
    assert_eq!(page["truncated"], false);
    assert!(!page.to_string().contains("private"));
    assert!(observe(&ledger, &Source::Inbox, anchor()).await.is_err());
}
