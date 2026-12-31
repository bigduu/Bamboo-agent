use crate::error::{json_error, or_respond, ResponseResult};
use std::collections::HashSet;
use std::fmt::Display;

use actix_web::{http::StatusCode, web, Error, HttpMessage, HttpRequest, HttpResponse, Result};
use chrono::{DateTime, Utc};
use serde_json::json;

use bamboo_domain::ledger::input::{parse_kind, parse_priority, parse_scope, parse_status};
use bamboo_domain::ledger::{LedgerRecord, LedgerScope, RecordActor, RecordKind, RecordStatus};
use bamboo_memory::ledger_store::store::prepare_upsert;
use bamboo_memory::ledger_store::{LedgerRecordDocument, LedgerStore, RecordFilter};

use crate::app_state::AppState;
use crate::schedule_app::ScheduleLedgerBridge;
use bamboo_memory::ledger_store::validate_record_title;

use super::types::{
    AgendaQuery, ListRecordsQuery, LocateRecordQuery, PatchRecordRequest, UpsertRecordRequest,
};

const DEFAULT_LIST_LIMIT: usize = 20;
const MAX_LIST_LIMIT: usize = 50;
const DEFAULT_AGENDA_HORIZON_DAYS: i64 = 7;

// ── actix entry points ──────────────────────────────────────────────────────
//
pub(super) struct LedgerApi {
    pub store: LedgerStore,
    pub bridge: ScheduleLedgerBridge,
}

fn ledger_store(state: &AppState) -> LedgerApi {
    LedgerApi {
        store: state.account_sink.ledger_store(state.app_data_dir.clone()),
        bridge: ScheduleLedgerBridge::new(state.schedule_store.clone()),
    }
}

fn conflict() -> HttpResponse {
    json_error(
        StatusCode::CONFLICT,
        "Ledger record changed. Reload before saving.",
    )
}

impl LedgerApi {
    async fn save(
        &self,
        record: LedgerRecord,
        body: Option<String>,
        expected: Option<DateTime<Utc>>,
        result: &str,
    ) -> Result<HttpResponse> {
        if let Err(error) = validate_record_title(&record.title) {
            return Ok(bad_request(error.to_string()));
        }
        let Some(doc) = self
            .store
            .write_if_current(record, body, expected)
            .await
            .map_err(|e| internal_server_error("save ledger record", e))?
        else {
            return Ok(conflict());
        };
        let (doc, synced) = match self.store.reconcile_schedules(&doc, &self.bridge).await {
            Ok(saved) => (saved, true),
            Err(error) => {
                tracing::warn!(record_id = %doc.record.id, %error, "ledger reminder reconciliation failed");
                (doc, false)
            }
        };
        Ok(HttpResponse::Ok().json(json!({"record":doc.record,"body":doc.body,"synced":synced,"success":true,"result":result})))
    }
}

#[derive(serde::Deserialize)]
pub struct TodoQuery {
    #[serde(default)]
    pub summary: bool,
}

/// All todo scopes, including projects outside the currently selected chat.
/// The sidebar requests only counts and recent reminder identities, never notes.
pub async fn todos(
    state: web::Data<AppState>,
    query: web::Query<TodoQuery>,
    req: HttpRequest,
) -> Result<HttpResponse> {
    use crate::handlers::settings::{bootstrap_access_snapshot, BootstrapRequestState};
    let config = state.config.read().await;
    if req
        .extensions()
        .get::<crate::codex_run_tokens::CodexRunAuthContext>()
        .is_some()
        || !matches!(
            bootstrap_access_snapshot(&config, &req).request_state,
            BootstrapRequestState::LocalBypass | BootstrapRequestState::Authenticated
        )
    {
        return Ok(json_error(
            StatusCode::FORBIDDEN,
            "verified owner access required",
        ));
    }
    drop(config);
    todos_core(&ledger_store(&state), query.summary).await
}

pub(super) async fn todos_core(api: &LedgerApi, summary: bool) -> Result<HttpResponse> {
    let keys = api
        .store
        .list_project_keys()
        .await
        .map_err(|e| internal_server_error("scan Ledger projects", e))?;
    let mut items = Vec::new();
    let mut alerts = Vec::new();
    let mut pending = 0usize;
    let now = Utc::now();
    for key in std::iter::once(None).chain(keys.iter().map(|k| Some(k.as_str()))) {
        let scope = if key.is_some() {
            LedgerScope::Project
        } else {
            LedgerScope::Global
        };
        let docs = api
            .store
            .list_records(
                scope,
                key,
                &RecordFilter {
                    include_terminal: !summary,
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| internal_server_error("list Ledger todos", e))?;
        for doc in docs {
            let r = &doc.record;
            if r.kind != RecordKind::Todo {
                continue;
            }
            if r.is_suggestion() && !r.status.is_terminal() {
                pending += 1;
            }
            if r.schedules_allowed() {
                for at in &r.time.remind_at {
                    if *at <= now && *at > now - chrono::Duration::minutes(2) {
                        alerts.push(json!({"id":r.id,"project_key":r.project_key,"title":r.title,"due_at":r.time.due_at,"at":at,"updated_at":r.updated_at}));
                    }
                }
            }
            if !summary {
                items.push(
                    json!({"record":r,"body":doc.body,"synced":api.bridge.synchronized(r).await}),
                );
            }
        }
    }
    Ok(HttpResponse::Ok()
        .insert_header(("Cache-Control", "private, no-store"))
        .json(json!({"pending":pending,"alerts":alerts,"items":items})))
}

/// `GET /api/v1/ledger/records`
pub async fn list_records(
    state: web::Data<AppState>,
    query: web::Query<ListRecordsQuery>,
) -> Result<HttpResponse> {
    list_records_core(&ledger_store(&state).store, query.into_inner()).await
}

/// `POST /api/v1/ledger/records`
pub async fn upsert_record(
    state: web::Data<AppState>,
    req: web::Json<UpsertRecordRequest>,
) -> Result<HttpResponse> {
    upsert_record_core(&ledger_store(&state), req.into_inner()).await
}

/// `PATCH /api/v1/ledger/records/{record_id}`
pub async fn patch_record(
    state: web::Data<AppState>,
    path: web::Path<String>,
    query: web::Query<LocateRecordQuery>,
    req: web::Json<PatchRecordRequest>,
) -> Result<HttpResponse> {
    patch_record_core(
        &ledger_store(&state),
        &path.into_inner(),
        query.into_inner(),
        req.into_inner(),
    )
    .await
}

/// `DELETE /api/v1/ledger/records/{record_id}`
pub async fn delete_record(
    state: web::Data<AppState>,
    path: web::Path<String>,
    query: web::Query<LocateRecordQuery>,
) -> Result<HttpResponse> {
    delete_record_core(
        &ledger_store(&state),
        &path.into_inner(),
        query.into_inner(),
    )
    .await
}

/// `GET /api/v1/ledger/agenda`
pub async fn agenda(
    state: web::Data<AppState>,
    query: web::Query<AgendaQuery>,
) -> Result<HttpResponse> {
    agenda_core(&ledger_store(&state).store, query.into_inner()).await
}

// ── response helpers (match the neighboring schedules handlers) ─────────────

fn internal_server_error(action: &str, error: impl Display) -> Error {
    crate::error::json_internal_server_error(format!("Failed to {action}: {error}"))
}

fn bad_request(message: impl Into<String>) -> HttpResponse {
    json_error(StatusCode::BAD_REQUEST, message)
}

fn record_not_found(record_id: &str) -> HttpResponse {
    HttpResponse::NotFound().json(json!({
        "error": crate::error::error_value("Record not found"),
        "record_id": record_id
    }))
}

// ── parsing helpers (same conventions as the `ledger` agent tool) ───────────

fn normalize_opt(value: Option<&str>) -> Option<String> {
    value.and_then(bamboo_domain::trim_nonempty_owned)
}

fn invalid_input(message: String) -> Box<HttpResponse> {
    Box::new(bad_request(message))
}

fn parse_csv<T: Eq + std::hash::Hash>(
    raw: Option<&str>,
    parse: fn(&str) -> std::result::Result<T, String>,
) -> ResponseResult<Option<HashSet<T>>> {
    let values = raw
        .unwrap_or_default()
        .split(',')
        .filter_map(bamboo_domain::trim_nonempty)
        .map(parse)
        .collect::<std::result::Result<HashSet<_>, _>>()
        .map_err(invalid_input)?;
    Ok((!values.is_empty()).then_some(values))
}

/// Resolve the scopes a read spans. Forgiving by design: `project` (or `all`)
/// without a `project_key` degrades to the global scope instead of erroring,
/// so a UI can always render *something*.
fn resolve_scopes(
    scope: Option<&str>,
    project_key: Option<String>,
) -> ResponseResult<Vec<(LedgerScope, Option<String>)>> {
    match scope.and_then(bamboo_domain::trim_nonempty) {
        Some("global") => Ok(vec![(LedgerScope::Global, None)]),
        Some("project") => match project_key {
            Some(key) => Ok(vec![(LedgerScope::Project, Some(key))]),
            None => Ok(vec![(LedgerScope::Global, None)]),
        },
        None | Some("all") => {
            let mut scopes = vec![(LedgerScope::Global, None)];
            if let Some(key) = project_key {
                scopes.push((LedgerScope::Project, Some(key)));
            }
            Ok(scopes)
        }
        Some(other) => Err(bad_request(format!(
            "scope must be global, project, or all, got: {other}"
        ))
        .into()),
    }
}

async fn locate_record(
    store: &LedgerStore,
    id: &str,
    scope: Option<LedgerScope>,
    project_key: Option<&str>,
) -> Result<Option<LedgerRecordDocument>> {
    store
        .locate_record(id, scope, project_key)
        .await
        .map_err(|error| internal_server_error("read ledger record", error))
}

fn valid_key(key: Option<&str>) -> bool {
    key.is_none_or(|k| !k.is_empty() && !k.contains(['/', '\\']) && k != "." && k != "..")
}

async fn record_for_edit(
    api: &LedgerApi,
    record_id: &str,
    query: LocateRecordQuery,
) -> Result<ResponseResult<LedgerRecord>> {
    let project_key = normalize_opt(query.project_key.as_deref());
    if !valid_key(project_key.as_deref()) {
        return Ok(Err(bad_request("Invalid project key").into()));
    }
    let scope = query.scope.as_deref().and_then(LedgerScope::parse);
    if (query.scope.is_some() && scope.is_none())
        || (scope == Some(LedgerScope::Project) && project_key.is_none())
    {
        return Ok(Err(bad_request("Invalid Ledger scope").into()));
    }
    Ok(
        locate_record(&api.store, record_id, scope, project_key.as_deref())
            .await?
            .map(|document| document.record)
            .ok_or_else(|| record_not_found(record_id).into()),
    )
}

fn update_fields(
    record: &mut LedgerRecord,
    title: Option<&str>,
    kind: Option<&str>,
    priority: Option<&str>,
    parent: Option<&str>,
    tags: Option<&[String]>,
) -> ResponseResult<()> {
    if let Some(title) = normalize_opt(title) {
        record.title = title;
    }
    if let Some(raw) = kind {
        record.kind = parse_kind(raw).map_err(invalid_input)?;
    }
    if let Some(raw) = priority {
        record.priority = parse_priority(raw).map_err(invalid_input)?;
    }
    if parent.is_some() {
        record.relations.parent_id = normalize_opt(parent);
    }
    if let Some(tags) = tags {
        record.tags = bamboo_memory::memory_store::normalize_tags(tags.iter());
    }
    Ok(())
}

fn relative_reminder(
    record: &mut LedgerRecord,
    lead: Option<u32>,
    explicit: bool,
) -> ResponseResult<()> {
    if explicit {
        record.time.reminder_lead_minutes = None;
    }
    if let Some(minutes) = lead {
        if minutes > 525600 || record.time.due_at.is_none() || explicit {
            return Err(
                bad_request("Relative reminders require a deadline and no explicit time").into(),
            );
        }
        record.time.reminder_lead_minutes = Some(minutes);
    }
    if let Some(minutes) = record.time.reminder_lead_minutes {
        if let Some(at) = record.time.due_at {
            let Some(reminder) = at.checked_sub_signed(chrono::Duration::minutes(minutes.into()))
            else {
                return Err(bad_request("Invalid reminder").into());
            };
            record.time.remind_at = vec![reminder];
        } else {
            record.time.remind_at.clear();
            record.time.reminder_lead_minutes = None;
        }
    }
    Ok(())
}

// ── core logic (unit-tested against a temp-dir store) ───────────────────────

pub(super) async fn list_records_core(
    store: &LedgerStore,
    query: ListRecordsQuery,
) -> Result<HttpResponse> {
    let project_key = normalize_opt(query.project_key.as_deref());
    if !valid_key(project_key.as_deref()) {
        return Ok(bad_request("Invalid project key"));
    }
    let scopes = or_respond!(resolve_scopes(query.scope.as_deref(), project_key));
    let statuses = or_respond!(parse_csv(query.status.as_deref(), parse_status));
    let kinds = or_respond!(parse_csv(query.kind.as_deref(), parse_kind));
    let filter = RecordFilter {
        statuses,
        kinds,
        parent_id: normalize_opt(query.parent_id.as_deref()),
        include_terminal: query.include_terminal.unwrap_or(false),
        ..RecordFilter::default()
    };
    let limit = query
        .limit
        .unwrap_or(DEFAULT_LIST_LIMIT)
        .clamp(1, MAX_LIST_LIMIT);

    let mut records = Vec::new();
    for (scope, key) in &scopes {
        let docs = store
            .list_records(*scope, key.as_deref(), &filter)
            .await
            .map_err(|error| internal_server_error("list ledger records", error))?;
        records.extend(docs.into_iter().map(|doc| doc.record));
    }
    let matched = records.len();
    records.truncate(limit);

    Ok(HttpResponse::Ok().json(json!({
        "records": records,
        "returned": records.len(),
        "matched": matched,
    })))
}

pub(super) async fn upsert_record_core(
    api: &LedgerApi,
    req: UpsertRecordRequest,
) -> Result<HttpResponse> {
    let explicit_scope = or_respond!(req
        .scope
        .as_deref()
        .and_then(bamboo_domain::trim_nonempty)
        .map(parse_scope)
        .transpose()
        .map_err(invalid_input));
    let project_key = normalize_opt(req.project_key.as_deref());
    if !valid_key(project_key.as_deref()) {
        return Ok(bad_request("Invalid project key"));
    }

    let existing = match normalize_opt(req.id.as_deref()) {
        Some(id) => locate_record(&api.store, &id, explicit_scope, project_key.as_deref()).await?,
        None => None,
    };

    let (mut record, revision) = or_respond!(prepare_upsert(
        existing,
        req.id.as_deref(),
        req.title.as_deref(),
        req.kind.as_deref()
    )
    .map_err(invalid_input));
    if revision.is_none() {
        record.source.created_by = RecordActor::User;
        if explicit_scope == Some(LedgerScope::Project) {
            let Some(key) = project_key else {
                return Ok(bad_request("project scope requires a project_key"));
            };
            record.scope = LedgerScope::Project;
            record.project_key = Some(key);
        }
    }
    or_respond!(update_fields(
        &mut record,
        None,
        None,
        req.priority.as_deref(),
        req.parent_id.as_deref(),
        req.tags.as_deref()
    ));
    or_respond!(record
        .time
        .apply_input(
            req.due_at.as_deref(),
            req.starts_at.as_deref(),
            req.ends_at.as_deref(),
            req.remind_at.as_deref(),
        )
        .map_err(invalid_input));

    let result = if revision.is_some() {
        "update"
    } else {
        "create"
    };
    or_respond!(relative_reminder(
        &mut record,
        req.reminder_lead_minutes,
        req.remind_at.is_some(),
    ));
    api.save(record, req.body, revision, result).await
}

pub(super) async fn patch_record_core(
    api: &LedgerApi,
    record_id: &str,
    query: LocateRecordQuery,
    req: PatchRecordRequest,
) -> Result<HttpResponse> {
    let existing = or_respond!(record_for_edit(api, record_id, query).await?);

    // Parse the status up front so an invalid one fails before any write.
    let status = or_respond!(req
        .status
        .as_deref()
        .map(parse_status)
        .transpose()
        .map_err(invalid_input));

    let revision = existing.updated_at;
    // A request editing tags cannot promote itself to a confirmed record.
    let can_confirm = !existing.status.is_terminal() && existing.is_suggestion();
    let can_snooze = existing.schedules_allowed();
    let mut record = existing;
    if req
        .expected_updated_at
        .is_some_and(|revision| revision != record.updated_at)
    {
        return Ok(conflict());
    }
    if req.title.as_ref().is_some_and(|v| v.trim().is_empty()) {
        return Ok(bad_request("Title cannot be blank"));
    }
    or_respond!(update_fields(
        &mut record,
        req.title.as_deref(),
        req.kind.as_deref(),
        req.priority.as_deref(),
        req.parent_id.as_deref(),
        req.tags.as_deref()
    ));
    if req.confirm {
        if !can_confirm {
            return Ok(conflict());
        }
        record.tags.retain(|tag| tag != "suggested");
    }
    if let Some(at) = req.snooze_at {
        let now = Utc::now();
        if !can_snooze
            || req.remind_at.is_some()
            || req.reminder_lead_minutes.is_some()
            || req.status.is_some()
            || at > now
            || !record.time.remind_at.contains(&at)
        {
            return Ok(conflict());
        }
        record.time.remind_at.retain(|t| *t != at);
        record
            .time
            .remind_at
            .push(now + chrono::Duration::minutes(10));
        record.time.reminder_lead_minutes = None;
    }
    if req.clear_due_at {
        record.time.due_at = None;
    }
    or_respond!(record
        .time
        .apply_input(
            req.due_at.as_deref(),
            req.starts_at.as_deref(),
            req.ends_at.as_deref(),
            req.remind_at.as_deref(),
        )
        .map_err(invalid_input));
    or_respond!(relative_reminder(
        &mut record,
        req.reminder_lead_minutes,
        req.remind_at.is_some(),
    ));
    if let Some(status) = status {
        record.transition_to(status, req.reason.as_deref());
    }
    api.save(record, req.body, Some(revision), "update").await
}

pub(super) async fn delete_record_core(
    api: &LedgerApi,
    record_id: &str,
    query: LocateRecordQuery,
) -> Result<HttpResponse> {
    let mut record = or_respond!(record_for_edit(api, record_id, query).await?);

    // Ledger records are never hard-deleted: DELETE is a cancel transition, so
    // history/audit stay intact and the id keeps resolving.
    let revision = record.updated_at;
    record.transition_to(RecordStatus::Cancelled, Some("deleted via API"));
    api.save(record, None, Some(revision), "cancel").await
}

pub(super) async fn agenda_core(store: &LedgerStore, query: AgendaQuery) -> Result<HttpResponse> {
    if !valid_key(query.project_key.as_deref()) {
        return Ok(bad_request("Invalid project key"));
    }
    let mut scopes: Vec<(LedgerScope, Option<String>)> = vec![(LedgerScope::Global, None)];
    if let Some(key) = normalize_opt(query.project_key.as_deref()) {
        scopes.push((LedgerScope::Project, Some(key)));
    }
    let horizon = query
        .horizon_days
        .unwrap_or(DEFAULT_AGENDA_HORIZON_DAYS)
        .clamp(1, 31);
    let snapshot = store
        .agenda(&scopes, Utc::now(), horizon)
        .await
        .map_err(|error| internal_server_error("build ledger agenda", error))?;
    Ok(HttpResponse::Ok().json(snapshot))
}
