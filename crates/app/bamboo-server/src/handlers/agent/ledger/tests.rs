//! Unit tests for the ledger HTTP core logic, run against a temp-dir
//! `LedgerStore` (no `AppState` needed — the actix entry points only add
//! store construction on top of the `*_core` functions tested here).

use actix_web::body::to_bytes;
use actix_web::http::StatusCode;
use actix_web::HttpResponse;
use chrono::{Duration, Utc};

use bamboo_domain::ledger::{LedgerScope, RecordStatus};
use bamboo_memory::ledger_store::LedgerStore;

use super::handlers::{
    agenda_core, delete_record_core, list_records_core, patch_record_core, upsert_record_core,
};
use super::types::{
    AgendaQuery, ListRecordsQuery, LocateRecordQuery, PatchRecordRequest, UpsertRecordRequest,
};

async fn response_json(response: HttpResponse) -> (StatusCode, serde_json::Value) {
    let status = response.status();
    let bytes = to_bytes(response.into_body()).await.expect("read body");
    let value = serde_json::from_slice(&bytes).expect("body is JSON");
    (status, value)
}

async fn temp_store() -> (tempfile::TempDir, super::handlers::LedgerApi) {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = LedgerStore::new(dir.path());
    let schedules = crate::schedule_app::ScheduleStore::new(dir.path().to_path_buf())
        .await
        .unwrap();
    (
        dir,
        super::handlers::LedgerApi {
            store,
            bridge: crate::schedule_app::ScheduleLedgerBridge::new(std::sync::Arc::new(schedules)),
        },
    )
}

fn upsert(title: &str) -> UpsertRecordRequest {
    UpsertRecordRequest {
        title: Some(title.to_string()),
        ..UpsertRecordRequest::default()
    }
}

async fn create_record(
    store: &super::handlers::LedgerApi,
    req: UpsertRecordRequest,
) -> serde_json::Value {
    let response = upsert_record_core(store, req).await.expect("upsert");
    let (status, body) = response_json(response).await;
    assert_eq!(status, StatusCode::OK, "create failed: {body}");
    body
}

#[actix_web::test]
async fn post_creates_record_with_user_actor_and_defaults() {
    let (_dir, store) = temp_store().await;
    let body = create_record(
        &store,
        UpsertRecordRequest {
            due_at: Some("2026-08-01T09:00:00Z".to_string()),
            tags: Some(vec!["Errands".to_string()]),
            ..upsert("Renew passport")
        },
    )
    .await;

    assert_eq!(body["result"], "create");
    let record = &body["record"];
    assert!(record["id"].as_str().unwrap().starts_with("rec_"));
    assert_eq!(record["title"], "Renew passport");
    assert_eq!(record["kind"], "todo");
    assert_eq!(record["status"], "open");
    assert_eq!(record["scope"], "global");
    assert_eq!(record["time"]["due_at"], "2026-08-01T09:00:00Z");
    assert_eq!(record["tags"][0], "errands");

    // HTTP-created records are user-authored (the tool layer writes as agent).
    // `source` is elided from JSON when it equals the default, so check the
    // typed record instead.
    let id = record["id"].as_str().unwrap();
    let doc = store
        .store
        .get_record(LedgerScope::Global, None, id)
        .await
        .expect("get")
        .expect("record exists");
    assert_eq!(
        doc.record.source.created_by,
        bamboo_domain::ledger::RecordActor::User
    );
}

#[actix_web::test]
async fn post_without_title_is_bad_request() {
    let (_dir, store) = temp_store().await;
    let response = upsert_record_core(&store, UpsertRecordRequest::default())
        .await
        .expect("upsert");
    let (status, body) = response_json(response).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["error"]["message"].as_str().unwrap().contains("title"));
}

#[actix_web::test]
async fn post_with_bad_datetime_is_bad_request() {
    let (_dir, store) = temp_store().await;
    let response = upsert_record_core(
        &store,
        UpsertRecordRequest {
            due_at: Some("next tuesday".to_string()),
            ..upsert("Bad date")
        },
    )
    .await
    .expect("upsert");
    let (status, body) = response_json(response).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["error"]["message"]
        .as_str()
        .unwrap()
        .contains("due_at"));
}

#[actix_web::test]
async fn post_project_scope_without_key_is_bad_request() {
    let (_dir, store) = temp_store().await;
    let response = upsert_record_core(
        &store,
        UpsertRecordRequest {
            scope: Some("project".to_string()),
            ..upsert("Project item")
        },
    )
    .await
    .expect("upsert");
    let (status, body) = response_json(response).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["error"]["message"]
        .as_str()
        .unwrap()
        .contains("project_key"));
}

#[actix_web::test]
async fn post_with_existing_id_updates_instead_of_creating() {
    let (_dir, store) = temp_store().await;
    let created = create_record(&store, upsert("Draft report")).await;
    let id = created["record"]["id"].as_str().unwrap().to_string();

    let body = create_record(
        &store,
        UpsertRecordRequest {
            id: Some(id.clone()),
            priority: Some("high".to_string()),
            ..UpsertRecordRequest::default()
        },
    )
    .await;
    assert_eq!(body["result"], "update");
    assert_eq!(body["record"]["id"], id.as_str());
    assert_eq!(body["record"]["title"], "Draft report");
    assert_eq!(body["record"]["priority"], "high");
}

#[actix_web::test]
async fn list_filters_by_status_and_reports_matched() {
    let (_dir, store) = temp_store().await;
    let first = create_record(&store, upsert("First")).await;
    create_record(&store, upsert("Second")).await;
    let first_id = first["record"]["id"].as_str().unwrap();
    store
        .store
        .transition_record(
            LedgerScope::Global,
            None,
            first_id,
            RecordStatus::Done,
            None,
        )
        .await
        .expect("transition")
        .expect("record exists");

    // Default listing hides terminal records.
    let response = list_records_core(&store.store, ListRecordsQuery::default())
        .await
        .expect("list");
    let (status, body) = response_json(response).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["matched"], 1);
    assert_eq!(body["records"][0]["title"], "Second");

    // Explicit status filter surfaces the done record.
    let response = list_records_core(
        &store.store,
        ListRecordsQuery {
            status: Some("done".to_string()),
            ..ListRecordsQuery::default()
        },
    )
    .await
    .expect("list");
    let (_, body) = response_json(response).await;
    assert_eq!(body["matched"], 1);
    assert_eq!(body["records"][0]["title"], "First");
}

#[actix_web::test]
async fn list_project_scope_without_key_degrades_to_global() {
    let (_dir, store) = temp_store().await;
    create_record(&store, upsert("Global item")).await;

    let response = list_records_core(
        &store.store,
        ListRecordsQuery {
            scope: Some("project".to_string()),
            ..ListRecordsQuery::default()
        },
    )
    .await
    .expect("list");
    let (status, body) = response_json(response).await;
    assert_eq!(status, StatusCode::OK, "forgiving scope must not error");
    assert_eq!(body["matched"], 1);
    assert_eq!(body["records"][0]["title"], "Global item");
}

#[actix_web::test]
async fn list_spans_global_and_project_scopes() {
    let (_dir, store) = temp_store().await;
    create_record(&store, upsert("Personal")).await;
    create_record(
        &store,
        UpsertRecordRequest {
            scope: Some("project".to_string()),
            project_key: Some("proj-a".to_string()),
            ..upsert("Work item")
        },
    )
    .await;

    let response = list_records_core(
        &store.store,
        ListRecordsQuery {
            project_key: Some("proj-a".to_string()),
            ..ListRecordsQuery::default()
        },
    )
    .await
    .expect("list");
    let (_, body) = response_json(response).await;
    assert_eq!(body["matched"], 2);

    let response = list_records_core(
        &store.store,
        ListRecordsQuery {
            scope: Some("global".to_string()),
            project_key: Some("proj-a".to_string()),
            ..ListRecordsQuery::default()
        },
    )
    .await
    .expect("list");
    let (_, body) = response_json(response).await;
    assert_eq!(body["matched"], 1);
    assert_eq!(body["records"][0]["title"], "Personal");
}

#[actix_web::test]
async fn list_rejects_unknown_scope() {
    let (_dir, store) = temp_store().await;
    let response = list_records_core(
        &store.store,
        ListRecordsQuery {
            scope: Some("universe".to_string()),
            ..ListRecordsQuery::default()
        },
    )
    .await
    .expect("list");
    let (status, _) = response_json(response).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[actix_web::test]
async fn patch_updates_fields_and_transitions_status_with_history() {
    let (_dir, store) = temp_store().await;
    let created = create_record(&store, upsert("Ship release")).await;
    let id = created["record"]["id"].as_str().unwrap().to_string();

    let response = patch_record_core(
        &store,
        &id,
        LocateRecordQuery::default(),
        PatchRecordRequest {
            title: Some("Ship release v2".to_string()),
            status: Some("done".to_string()),
            reason: Some("shipped".to_string()),
            ..PatchRecordRequest::default()
        },
    )
    .await
    .expect("patch");
    let (status, body) = response_json(response).await;
    assert_eq!(status, StatusCode::OK);
    let record = &body["record"];
    assert_eq!(record["title"], "Ship release v2");
    assert_eq!(record["status"], "done");
    // The status change went through transition_record: history is recorded.
    assert_eq!(record["transitions"][0]["to_status"], "done");
    assert_eq!(record["transitions"][0]["reason"], "shipped");
}

#[actix_web::test]
async fn patch_unknown_record_is_not_found() {
    let (_dir, store) = temp_store().await;
    let response = patch_record_core(
        &store,
        "rec_missing",
        LocateRecordQuery::default(),
        PatchRecordRequest::default(),
    )
    .await
    .expect("patch");
    let (status, body) = response_json(response).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["record_id"], "rec_missing");
}

#[actix_web::test]
async fn patch_locates_project_record_via_query_key() {
    let (_dir, store) = temp_store().await;
    let created = create_record(
        &store,
        UpsertRecordRequest {
            scope: Some("project".to_string()),
            project_key: Some("proj-a".to_string()),
            ..upsert("Project task")
        },
    )
    .await;
    let id = created["record"]["id"].as_str().unwrap().to_string();

    // Without the project_key the record is invisible…
    let response = patch_record_core(
        &store,
        &id,
        LocateRecordQuery::default(),
        PatchRecordRequest::default(),
    )
    .await
    .expect("patch");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    // …with it, the project scope is searched.
    let response = patch_record_core(
        &store,
        &id,
        LocateRecordQuery {
            scope: None,
            project_key: Some("proj-a".to_string()),
        },
        PatchRecordRequest {
            priority: Some("critical".to_string()),
            ..PatchRecordRequest::default()
        },
    )
    .await
    .expect("patch");
    let (status, body) = response_json(response).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["record"]["priority"], "critical");
}

#[actix_web::test]
async fn delete_cancels_instead_of_removing() {
    let (_dir, store) = temp_store().await;
    let created = create_record(&store, upsert("Obsolete task")).await;
    let id = created["record"]["id"].as_str().unwrap().to_string();

    let response = delete_record_core(&store, &id, LocateRecordQuery::default())
        .await
        .expect("delete");
    let (status, body) = response_json(response).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["success"], true);
    assert_eq!(body["record"]["status"], "cancelled");
    assert_eq!(
        body["record"]["transitions"][0]["reason"],
        "deleted via API"
    );

    // The document survives (never hard-deleted).
    let doc = store
        .store
        .get_record(LedgerScope::Global, None, &id)
        .await
        .expect("get")
        .expect("record still on disk");
    assert_eq!(doc.record.status, RecordStatus::Cancelled);

    // Deleting again is an idempotent success.
    let response = delete_record_core(&store, &id, LocateRecordQuery::default())
        .await
        .expect("delete twice");
    let (status, body) = response_json(response).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["success"], true);
}

#[actix_web::test]
async fn delete_unknown_record_is_not_found() {
    let (_dir, store) = temp_store().await;
    let response = delete_record_core(&store, "rec_nope", LocateRecordQuery::default())
        .await
        .expect("delete");
    let (status, _) = response_json(response).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[actix_web::test]
async fn agenda_buckets_overdue_and_upcoming() {
    let (_dir, store) = temp_store().await;
    let now = Utc::now();
    create_record(
        &store,
        UpsertRecordRequest {
            due_at: Some((now - Duration::days(1)).to_rfc3339()),
            ..upsert("Late item")
        },
    )
    .await;
    create_record(
        &store,
        UpsertRecordRequest {
            due_at: Some((now + Duration::days(3)).to_rfc3339()),
            ..upsert("Later this week")
        },
    )
    .await;
    create_record(&store, upsert("Undated idea")).await;

    let response = agenda_core(&store.store, AgendaQuery::default())
        .await
        .expect("agenda");
    let (status, body) = response_json(response).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["overdue"][0]["title"], "Late item");
    assert_eq!(body["upcoming"][0]["title"], "Later this week");
    assert_eq!(body["undated"][0]["title"], "Undated idea");
}

#[actix_web::test]
async fn agenda_clamps_horizon() {
    let (_dir, store) = temp_store().await;
    let now = Utc::now();
    create_record(
        &store,
        UpsertRecordRequest {
            due_at: Some((now + Duration::days(3)).to_rfc3339()),
            ..upsert("Three days out")
        },
    )
    .await;

    // horizon_days=0 clamps to 1: the 3-days-out item falls outside it.
    let response = agenda_core(
        &store.store,
        AgendaQuery {
            horizon_days: Some(0),
            ..AgendaQuery::default()
        },
    )
    .await
    .expect("agenda");
    let (_, body) = response_json(response).await;
    assert_eq!(body["upcoming"].as_array().map(Vec::len).unwrap_or(0), 0);

    // horizon_days=999 clamps to 31 and still works.
    let response = agenda_core(
        &store.store,
        AgendaQuery {
            horizon_days: Some(999),
            ..AgendaQuery::default()
        },
    )
    .await
    .expect("agenda");
    let (_, body) = response_json(response).await;
    assert_eq!(body["upcoming"][0]["title"], "Three days out");
}

#[actix_web::test]
async fn todo_confirmation_reschedules_rejects_stale_edits_and_releases() {
    use bamboo_domain::ledger::{LedgerRecord, RecordActor, RecordKind};
    let (_dir, api) = temp_store().await;
    let mut candidate = LedgerRecord::new("candidate", RecordKind::Todo, "Check release");
    candidate.source.created_by = RecordActor::Extractor;
    candidate.tags = vec!["suggested".into(), "other".into()];
    candidate.scope = LedgerScope::Project;
    candidate.project_key = Some("p1".into());
    let due = Utc::now() + Duration::hours(3);
    candidate.time.due_at = Some(due);
    let saved = api
        .store
        .write_record(candidate, Some("note".into()))
        .await
        .unwrap();
    let query = LocateRecordQuery {
        project_key: Some("p1".into()),
        scope: Some("project".into()),
    };
    create_record(
        &api,
        UpsertRecordRequest {
            id: Some("candidate".into()),
            ..upsert("Global")
        },
    )
    .await;
    let (_, list) = response_json(super::handlers::todos_core(&api, false).await.unwrap()).await;
    assert_eq!(list["pending"], 1);
    assert_eq!(list["items"].as_array().unwrap().len(), 2);

    let request = PatchRecordRequest {
        confirm: true,
        expected_updated_at: Some(saved.record.updated_at),
        title: Some("Ship".into()),
        reminder_lead_minutes: Some(30),
        ..Default::default()
    };
    let (status, body) = response_json(
        patch_record_core(&api, "candidate", query.clone(), request.clone())
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["synced"], true);
    assert_eq!(body["body"].as_str().unwrap().trim(), "note");
    assert_eq!(body["record"]["tags"], serde_json::json!(["other"]));
    assert_eq!(
        body["record"]["time"]["remind_at"][0],
        serde_json::json!(due - Duration::minutes(30))
    );
    let id = body["record"]["schedule_ids"][0].as_str().unwrap();
    assert!(api.bridge.store.get_schedule(id).await.unwrap().enabled);
    assert_eq!(
        patch_record_core(&api, "candidate", query.clone(), request)
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    let (_, body2) = response_json(
        patch_record_core(
            &api,
            "candidate",
            query.clone(),
            PatchRecordRequest {
                due_at: Some((due + Duration::hours(1)).to_rfc3339()),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
    )
    .await;
    assert!(api.bridge.store.get_schedule(id).await.is_none());
    let id2 = body2["record"]["schedule_ids"][0].as_str().unwrap();
    assert!(api.bridge.store.get_schedule(id2).await.is_some());
    api.bridge.store.delete_schedule(id2).await.unwrap();
    let (_, list) = response_json(super::handlers::todos_core(&api, false).await.unwrap()).await;
    assert_eq!(list["pending"], 0);
    assert_eq!(list["items"][1]["synced"], false);
    let (_, repaired) = response_json(
        patch_record_core(&api, "candidate", query.clone(), Default::default())
            .await
            .unwrap(),
    )
    .await;
    let id3 = repaired["record"]["schedule_ids"][0].as_str().unwrap();
    assert!(api.bridge.store.get_schedule(id3).await.is_some());
    let (_, done) = response_json(
        patch_record_core(
            &api,
            "candidate",
            query.clone(),
            PatchRecordRequest {
                status: Some("done".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
    )
    .await;
    assert_eq!(done["synced"], true);
    assert!(api.bridge.store.get_schedule(id3).await.is_none());
    assert!(done["record"].get("schedule_ids").is_none());
    let (_, reopened) = response_json(
        patch_record_core(
            &api,
            "candidate",
            query.clone(),
            PatchRecordRequest {
                status: Some("open".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
    )
    .await;
    let id4 = reopened["record"]["schedule_ids"][0].as_str().unwrap();
    delete_record_core(&api, "candidate", query).await.unwrap();
    assert!(api.bridge.store.get_schedule(id4).await.is_none());
    assert_eq!(
        api.store
            .get_record(LedgerScope::Global, None, "candidate")
            .await
            .unwrap()
            .unwrap()
            .record
            .title,
        "Global"
    );
}

#[actix_web::test]
async fn recent_reminder_snooze_preserves_other_times_and_rejects_replay() {
    let (_dir, api) = temp_store().await;
    let fired = Utc::now() - Duration::seconds(5);
    let later = Utc::now() + Duration::days(1);
    let saved = create_record(
        &api,
        UpsertRecordRequest {
            remind_at: Some(vec![fired.to_rfc3339(), later.to_rfc3339()]),
            ..upsert("Two reminders")
        },
    )
    .await;
    let id = saved["record"]["id"].as_str().unwrap();
    let (_, summary) = response_json(super::handlers::todos_core(&api, true).await.unwrap()).await;
    assert_eq!(summary["alerts"][0]["id"], id);
    assert!(summary["items"].as_array().unwrap().is_empty());
    let patch = PatchRecordRequest {
        snooze_at: Some(fired),
        ..Default::default()
    };
    let (_, updated) = response_json(
        patch_record_core(&api, id, Default::default(), patch.clone())
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(updated["synced"], true);
    assert_eq!(
        updated["record"]["time"]["remind_at"][0],
        serde_json::json!(later)
    );
    assert_eq!(
        updated["record"]["schedule_ids"].as_array().unwrap().len(),
        2
    );
    assert_eq!(
        patch_record_core(&api, id, Default::default(), patch)
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    let (_, summary) = response_json(super::handlers::todos_core(&api, true).await.unwrap()).await;
    assert!(summary["alerts"].as_array().unwrap().is_empty());
}
