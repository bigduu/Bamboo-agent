use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use actix_web::{web, HttpResponse, Result};
use bamboo_agent_core::SessionKind;
use bamboo_storage::SessionIndexEntry;

use crate::app_state::AppState;
use crate::error::AppError;
use crate::handlers::agent::{
    local_chat, running_session_ids, sessions::PROJECT_CATEGORY_LIST_FEATURE,
};

use super::super::super::types::{
    GetSessionResponse, ListSessionsQuery, ListSessionsResponse, SessionActiveWorkflow,
    SessionSummary,
};
use super::running::is_session_running;

fn reconcile_local_status(
    state: &AppState,
    entry: &mut SessionIndexEntry,
    running: &mut HashSet<String>,
) {
    if state
        .local_chats
        .live(&entry.id)
        .is_some_and(|run| run.progress.borrow().terminal.is_none())
    {
        entry.last_run_status = Some("running".into());
        running.insert(entry.id.clone());
    } else if entry.last_run_status.as_deref() == Some("pending") {
        // A cold delegated turn can attach to its existing Child when opened.
        running.insert(entry.id.clone());
    } else if entry.last_run_status.as_deref() == Some("running") {
        entry.last_run_status = Some("error".into());
        entry.last_run_error = bamboo_storage::local_chat::Outcome::Interrupted
            .error()
            .map(str::to_owned);
    }
}

/// Default page size for `GET /api/v1/sessions` when the client omits `limit`.
/// Deliberately generous so a typical client sees all of its recent sessions in
/// one page, while still bounding the response so the list can't grow without
/// limit as session count grows forever (#252).
const DEFAULT_SESSIONS_PAGE: usize = 200;
/// Hard cap on the page size, so a client-supplied `limit` can't force an
/// unbounded read (mirrors the metrics `normalize_limit` clamp). (#252)
const MAX_SESSIONS_PAGE: usize = 1000;

/// Resolve the effective page size: the default when omitted, otherwise clamped
/// to `1..=MAX_SESSIONS_PAGE`. Never unbounded. (#252)
fn clamp_page_size(limit: Option<usize>) -> usize {
    limit
        .unwrap_or(DEFAULT_SESSIONS_PAGE)
        .clamp(1, MAX_SESSIONS_PAGE)
}

fn session_list_page<'a>(
    published: impl Iterator<Item = &'a SessionIndexEntry>,
    local: &[SessionIndexEntry],
    running: &HashSet<String>,
    matches: impl Fn(&SessionIndexEntry) -> bool,
    offset: usize,
    limit: usize,
) -> (usize, Vec<SessionSummary>) {
    struct Row<'a> {
        entry: &'a SessionIndexEntry,
        local: bool,
        position: usize,
    }

    let actors = published
        .filter(|entry| {
            entry.session_origin.as_deref()
                != Some(bamboo_storage::local_chat::DELEGATION_LINEAGE_ORIGIN)
        })
        .enumerate()
        .map(|(position, entry)| Row {
            entry,
            local: false,
            position,
        });
    let chats = local.iter().enumerate().map(|(position, entry)| Row {
        entry,
        local: true,
        position,
    });

    // Counts cover the full visible catalog, even when children are filtered
    // out or lie on another page.
    let mut running_child_counts = HashMap::<&str, u32>::new();
    let mut subagent_counts = HashMap::<&str, u32>::new();
    let mut candidates = Vec::new();
    for row in actors.chain(chats) {
        let entry = row.entry;
        if entry.kind == SessionKind::Child {
            *subagent_counts.entry(&entry.root_session_id).or_default() += 1;
        }
        if running.contains(&entry.id) {
            if let Some(parent_id) = &entry.parent_session_id {
                *running_child_counts.entry(parent_id).or_default() += 1;
            }
        }
        if matches(entry) {
            candidates.push(row);
        }
    }

    let total = candidates.len();
    let end = offset.saturating_add(limit).min(total);
    if offset >= end {
        return (total, Vec::new());
    }
    let compare = |left: &Row<'_>, right: &Row<'_>| {
        let updated = || right.entry.updated_at.cmp(&left.entry.updated_at);
        let order = if local.is_empty() {
            updated()
        } else {
            // Keep the tie order of the two original stable sorts: Actors by
            // updated_at, then local chats in registry order.
            right
                .entry
                .last_activity_at
                .cmp(&left.entry.last_activity_at)
                .then_with(|| left.local.cmp(&right.local))
                .then_with(|| {
                    if left.local {
                        Ordering::Equal
                    } else {
                        updated()
                    }
                })
        };
        order.then_with(|| left.position.cmp(&right.position))
    };
    if end < total {
        candidates.select_nth_unstable_by(end, compare);
        candidates.truncate(end);
    }
    if offset > 0 {
        candidates.select_nth_unstable_by(offset, compare);
    }
    let page = &mut candidates[offset..];
    page.sort_unstable_by(compare);
    let sessions = page
        .iter()
        .map(|row| {
            let entry = row.entry;
            let mut summary =
                SessionSummary::from_entry(entry.clone(), running.contains(&entry.id));
            summary.running_child_count = running_child_counts
                .get(summary.id.as_str())
                .copied()
                .unwrap_or(0);
            summary.refresh_activity();
            summary.subagent_count = subagent_counts
                .get(summary.id.as_str())
                .copied()
                .unwrap_or(0);
            summary
        })
        .collect();
    (total, sessions)
}

/// `GET /api/v1/sessions`
pub async fn list_sessions(
    state: web::Data<AppState>,
    query: web::Query<ListSessionsQuery>,
) -> Result<HttpResponse> {
    let project_id = query
        .project_id
        .as_ref()
        .map(bamboo_domain::ProjectId::as_str);
    let filter_by_category = query.category.is_some() || query.uncategorized;
    if filter_by_category && project_id.is_none() {
        return Err(AppError::BadRequest("Category filters require project_id".into()).into());
    }
    if query.category.is_some() && query.uncategorized {
        return Err(
            AppError::BadRequest("Choose either category or uncategorized=true".into()).into(),
        );
    }
    let category = query
        .category
        .as_deref()
        .map(bamboo_domain::normalize_session_category)
        .transpose()
        .map_err(|error| AppError::BadRequest(error.to_string()))?;

    let mut running = running_session_ids(&state).await;
    let mut local = state.local_chats.list().await;
    for entry in &mut local {
        reconcile_local_status(&state, entry, &mut running);
    }
    let limit = clamp_page_size(query.limit);
    let offset = query.offset.unwrap_or(0);
    let (total, sessions) = state
        .session_store
        .with_published_session_entries(|entries| {
            session_list_page(
                entries,
                &local,
                &running,
                |entry| {
                    query.kind.is_none_or(|kind| entry.kind == kind)
                        && query
                            .root_session_id
                            .as_deref()
                            .is_none_or(|root_session_id| entry.root_session_id == root_session_id)
                        && project_id
                            .is_none_or(|id| entry.project_id.as_deref().map(str::trim) == Some(id))
                        && (!filter_by_category
                            || (entry.kind == SessionKind::Root
                                && entry.category.as_deref() == category))
                },
                offset,
                limit,
            )
        })
        .await;
    let offset = offset.min(total);

    let end = offset + sessions.len();
    let next_offset = if end < total { Some(end) } else { None };

    Ok(HttpResponse::Ok().json(ListSessionsResponse {
        sessions,
        total,
        limit,
        offset,
        next_offset,
        features: crate::handlers::agent::worktrees::FEATURES
            .iter()
            .copied()
            .chain([
                "session_compaction_status",
                "session_compaction_history",
                "context_state_first",
                crate::handlers::workspace::WORKSPACE_FOLDER_PICKER_FEATURE,
                crate::handlers::agent::side_chat::FEATURE,
                crate::discussions::FEATURE,
                crate::discussions::MULTIPLE_MENTIONS_FEATURE,
                crate::discussions::PARTICIPATION_FEATURE,
                crate::discussions::ACTIVITY_FEATURE,
                crate::discussions::MANAGEMENT_FEATURE,
                crate::discussions::guests::FEATURE,
                "work_session_binding",
                PROJECT_CATEGORY_LIST_FEATURE,
            ])
            .collect(),
    }))
}

/// `GET /api/v1/sessions/{session_id}`
pub async fn get_session(
    state: web::Data<AppState>,
    path: web::Path<String>,
) -> Result<HttpResponse> {
    let session_id = path.into_inner();
    if state.local_chats.contains(&session_id).await {
        let mut entry = match state
            .local_chats
            .read(&session_id, |log, _, _| log.index_entry(&session_id))
            .await
        {
            Ok(Some(entry)) => entry,
            Ok(None) => {
                return Ok(local_chat::storage_error(
                    std::io::ErrorKind::NotFound.into(),
                ))
            }
            Err(error) => return Ok(local_chat::storage_error(error)),
        };
        let mut running = std::collections::HashSet::new();
        reconcile_local_status(&state, &mut entry, &mut running);
        let provider = entry
            .model_ref
            .as_ref()
            .map(|target| target.provider.clone());
        let mut session = SessionSummary::from_entry(entry, running.contains(&session_id));
        session.thinking_mode = Some(bamboo_domain::RootThinkingMode::Standard);
        session.root_orchestration_only = Some(false);
        session.live_model_selection = Some(false);
        session.provider = provider;
        return Ok(HttpResponse::Ok().json(GetSessionResponse { session }));
    }
    match state.session_store.get_index_entry(&session_id).await {
        Some(entry) => {
            let is_running = is_session_running(&state, &session_id).await;
            let running = running_session_ids(&state).await;
            let (running_child_count, subagent_count) = state
                .session_store
                .session_child_counts(&session_id, &running)
                .await;
            let mut summary = SessionSummary::from_entry(entry, is_running);
            summary.running_child_count = running_child_count;
            // The authoritative session is loaded just below, so the detail read
            // re-derives `activity` from it rather than from the index mirror.
            summary.subagent_count = subagent_count;

            // Load the authoritative session once for both its ETag and the
            // public-safe active Workflow identity. The index deliberately
            // does not mirror this richer lifecycle object.
            let read_status = async {
                let status = state.storage.load_session_status(&session_id).await?;
                // Interrupted-resume eligibility inspects the actual transcript
                // and tool chains. Ordinary detail reads only need control fields.
                if !is_running
                    && running_child_count == 0
                    && status.as_ref().is_some_and(|session| {
                        crate::skill_runtime::registered_main(session)
                            && matches!(
                                session.last_run_status().as_deref(),
                                Some("running" | "error" | "failed" | "timeout" | "cancelled")
                            )
                    })
                {
                    state.storage.load_session(&session_id).await
                } else {
                    Ok(status)
                }
            };
            let durable_session = match read_status.await {
                Ok(Some(session)) => session,
                Ok(None) => {
                    tracing::warn!(
                        %session_id,
                        "session index entry has no authoritative durable session"
                    );
                    return Ok(HttpResponse::NotFound().json(serde_json::json!({
                        "error": crate::error::error_value("Session not found"),
                        "session_id": session_id
                    })));
                }
                Err(error) => {
                    tracing::error!(
                        %session_id,
                        %error,
                        "failed to load authoritative session detail"
                    );
                    if error
                        .get_ref()
                        .is_some_and(|cause| cause.is::<bamboo_domain::SessionAuthorityConflict>())
                    {
                        return Ok(HttpResponse::Conflict().json(serde_json::json!({
                            "error": {
                                "type": "api_error",
                                "code": "session_authority_unavailable",
                                "message": "Session authority could not be verified; recover the session before retrying",
                            },
                            "session_id": session_id,
                        })));
                    }
                    return Ok(crate::error::json_error(
                        actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                        "Failed to load session detail",
                    ));
                }
            };
            summary.category = durable_session.category().map(str::to_owned);
            // Pair this optional receipt with its exact canonical error; keep
            // the existing index presentation for legacy failures without one.
            if let Some(diagnostic) = durable_session.last_run_diagnostic() {
                summary.last_run_error = durable_session.last_run_error();
                summary.last_run_diagnostic = Some(diagnostic);
            }
            summary.execution_compatibility = Some(durable_session.execution_compatibility());
            summary.root_orchestration_only =
                Some(durable_session.root_orchestration_only_enabled());
            summary.thinking_mode = Some(durable_session.root_thinking_mode());
            summary.live_model_selection = Some(
                bamboo_engine::session_app::provider_model::supports_live_model_selection(
                    &durable_session,
                ),
            );
            summary.model.clone_from(&durable_session.model);
            summary.model_ref.clone_from(&durable_session.model_ref);
            summary.provider = durable_session.provider_name();
            summary.reasoning_effort = durable_session.reasoning_effort;
            if let Some(runtime) = durable_session.agent_runtime_state.as_ref() {
                summary.permission_mode = runtime.effective_permission_mode();
                summary.bypass_permissions =
                    summary.permission_mode != bamboo_domain::SessionPermissionMode::Default;
            }
            summary.supervisor_dispatch_inherits_permission_mode = durable_session
                .supervisor_incarnation_id()
                .is_some()
                .then_some(true);
            summary.adopt_activity_waits(&durable_session);
            summary.resume_interrupted = Some(
                running_child_count == 0
                    && crate::handlers::agent::execute::interrupted::can_offer(
                        &state,
                        &durable_session,
                    )
                    .await,
            );
            if durable_session.kind == SessionKind::Root
                && durable_session.parent_session_id.is_none()
            {
                summary.root_mode_transition_epoch =
                    Some(durable_session.root_mode_transition_epoch);
                summary.root_mode_birth_token = Some(durable_session.root_mode_birth_token());
                summary.root_tool_authority_revision =
                    Some(durable_session.root_tool_authority_revision);
            }
            let selected_catalog = durable_session
                .metadata
                .get(bamboo_skills::runtime_metadata::SKILL_RUNTIME_SELECTED_CATALOG_KEY)
                .and_then(|raw| {
                    serde_json::from_str::<Vec<bamboo_skills::WorkflowCatalogEntry>>(raw)
                        .map_err(|error| {
                            tracing::warn!(
                                %session_id,
                                %error,
                                "ignored invalid pinned workflow catalog metadata in session detail"
                            );
                        })
                        .ok()
                })
                .unwrap_or_default();
            // Conflicting execution state remains opaque on read. History and
            // the compatibility report stay available without interpreting a
            // retained Workflow payload under this runtime's older contract.
            summary.active_workflow = if !durable_session
                .execution_compatibility()
                .execution_allowed
            {
                None
            } else {
                match durable_session
                    .metadata
                    .get(bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY)
                {
                    Some(raw) => match serde_json::from_str::<bamboo_skills::ActiveWorkflow>(raw) {
                        Ok(active) => {
                            let entry = selected_catalog.iter().find(|entry| {
                                entry.id == active.id
                                    && entry.source == active.source
                                    && entry.revision == active.revision
                            });
                            Some(SessionActiveWorkflow::from_active(active, entry))
                        }
                        Err(error) => {
                            tracing::error!(
                                %session_id,
                                %error,
                                "active Workflow metadata is malformed in authoritative session detail"
                            );
                            return Ok(crate::error::json_error(
                                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                                "Failed to load active Workflow state",
                            ));
                        }
                    },
                    None => None,
                }
            };
            // Surface the session ETag (`metadata_version`) so clients can send
            // it back as `If-Match` on metadata writes (optimistic concurrency).
            let etag = durable_session.metadata_version;
            if summary
                .supervisor_dispatch_inherits_permission_mode
                .is_some()
            {
                summary.supervisor_permission_etag = Some(format!("\"{etag}\""));
            }

            let mut response = HttpResponse::Ok();
            response.insert_header((actix_web::http::header::ETAG, format!("\"{etag}\"")));
            Ok(response.json(GetSessionResponse { session: summary }))
        }
        None => Ok(HttpResponse::NotFound().json(serde_json::json!({
            // Canonical nested error envelope — matches `AppError`'s shape
            // (#251 finding 2), with `session_id` kept as a sibling field.
            "error": crate::error::error_value("Session not found"),
            "session_id": session_id
        }))),
    }
}

// Pure clamp unit test — kept in its own module that does NOT import
// `actix_web::test`, so the built-in `#[test]` attribute isn't shadowed by the
// actix test-macro re-export.
#[cfg(test)]
mod clamp_tests {
    use super::{
        clamp_page_size, session_list_page, HashSet, SessionIndexEntry, SessionKind,
        DEFAULT_SESSIONS_PAGE, MAX_SESSIONS_PAGE,
    };
    use chrono::{DateTime, TimeDelta, Utc};

    #[test]
    fn clamp_page_size_defaults_and_caps() {
        // Omitted → the bounded default, never an unbounded read (#252).
        assert_eq!(clamp_page_size(None), DEFAULT_SESSIONS_PAGE);
        // In-range passes through untouched.
        assert_eq!(clamp_page_size(Some(50)), 50);
        // Over the hard cap is clamped down; zero is clamped up to 1.
        assert_eq!(clamp_page_size(Some(10_000_000)), MAX_SESSIONS_PAGE);
        assert_eq!(clamp_page_size(Some(0)), 1);
    }

    #[test]
    fn page_selection_keeps_ties_and_counts_children_outside_the_filter() {
        let entry = |id: &str, updated: i64, activity: i64| SessionIndexEntry {
            id: id.into(),
            kind: SessionKind::Root,
            updated_at: DateTime::<Utc>::UNIX_EPOCH + TimeDelta::seconds(updated),
            last_activity_at: DateTime::<Utc>::UNIX_EPOCH + TimeDelta::seconds(activity),
            ..Default::default()
        };
        let child = SessionIndexEntry {
            kind: SessionKind::Child,
            root_session_id: "actor-first".into(),
            parent_session_id: Some("actor-first".into()),
            ..entry("child", 5, 5)
        };
        let hidden = SessionIndexEntry {
            id: "hidden".into(),
            session_origin: Some(bamboo_storage::local_chat::DELEGATION_LINEAGE_ORIGIN.into()),
            ..child.clone()
        };
        let actors = [
            entry("actor-first", 2, 1),
            entry("actor-newer", 3, 1),
            entry("actor-second", 2, 1),
            entry("actor-quiet", 4, 0),
            child,
            hidden,
        ];
        let chats = [entry("chat-first", 0, 1), entry("chat-second", 4, 1)];
        let running = HashSet::from(["child".into(), "hidden".into()]);
        let actor_order = ["actor-quiet", "actor-newer", "actor-first", "actor-second"];
        let mixed_order = [
            "actor-newer",
            "actor-first",
            "actor-second",
            "chat-first",
            "chat-second",
            "actor-quiet",
        ];

        for (local, expected) in [(&[][..], &actor_order[..]), (&chats[..], &mixed_order[..])] {
            for offset in (0..=expected.len()).chain([usize::MAX]) {
                for limit in [1, 2, 100] {
                    let (total, page) = session_list_page(
                        actors.iter(),
                        local,
                        &running,
                        |row| row.kind == SessionKind::Root,
                        offset,
                        limit,
                    );
                    let expected_page: Vec<_> =
                        expected.iter().copied().skip(offset).take(limit).collect();
                    assert_eq!(total, expected.len());
                    assert_eq!(
                        page.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(),
                        expected_page
                    );
                    if let Some(parent) = page.iter().find(|row| row.id == "actor-first") {
                        assert_eq!(parent.subagent_count, 1);
                        assert_eq!(parent.running_child_count, 1);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod pagination_http_tests {
    use actix_web::{test, web, App};
    use bamboo_domain::{ProjectId, SESSION_CATEGORY_METADATA_KEY};
    use chrono::{Duration, Utc};
    use serde_json::Value;
    use tempfile::tempdir;

    use super::{DEFAULT_SESSIONS_PAGE, MAX_SESSIONS_PAGE};
    use crate::routes::configure_routes;
    use crate::AppState;
    use bamboo_agent_core::Session;

    async fn app_state_with_sessions(n: usize) -> web::Data<AppState> {
        let temp_dir = tempdir().expect("tempdir");
        bamboo_config::paths::init_bamboo_dir(temp_dir.path().to_path_buf());
        let state = web::Data::new(
            AppState::new(temp_dir.path().to_path_buf())
                .await
                .expect("app state"),
        );
        for i in 0..n {
            let mut session = Session::new(format!("sess-{i:03}"), "model");
            state.save_and_cache_session(&mut session).await;
        }
        state
    }

    /// Omitting `limit` returns the server default page size (bounded), and a
    /// `limit` above the hard max is clamped to the max — mirrors the metrics
    /// `normalize_limit` clamp. Without the pagination fix the response carries
    /// no `limit` field at all, so these assertions fail. (#252)
    #[actix_web::test]
    async fn list_sessions_default_and_max_are_enforced() {
        let state = app_state_with_sessions(3).await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        // No params → the effective page size is the server default, not unbounded.
        let resp: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/sessions")
                .to_request(),
        )
        .await;
        assert_eq!(resp["limit"], DEFAULT_SESSIONS_PAGE as u64);
        assert_eq!(resp["total"], 3);
        assert_eq!(resp["sessions"].as_array().unwrap().len(), 3);
        // Everything fits on the first page, so there is no next page.
        assert!(resp.get("next_offset").is_none() || resp["next_offset"].is_null());

        // A `limit` above the hard cap is clamped down to the max.
        let capped: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/sessions?limit=10000000")
                .to_request(),
        )
        .await;
        assert_eq!(capped["limit"], MAX_SESSIONS_PAGE as u64);
    }

    /// `limit`/`offset` slice the newest-first list and `next_offset` walks the
    /// pages, ending at `None` on the last page. (#252)
    #[actix_web::test]
    async fn list_sessions_pages_with_limit_and_offset() {
        let state = app_state_with_sessions(3).await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        // First page of 2 of 3 → a next page starts at offset 2.
        let page1: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/sessions?limit=2")
                .to_request(),
        )
        .await;
        assert_eq!(page1["total"], 3);
        assert_eq!(page1["limit"], 2);
        assert_eq!(page1["offset"], 0);
        assert_eq!(page1["sessions"].as_array().unwrap().len(), 2);
        assert_eq!(page1["next_offset"], 2);

        // Second page picks up the remaining 1 and reports no further page.
        let page2: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/sessions?limit=2&offset=2")
                .to_request(),
        )
        .await;
        assert_eq!(page2["offset"], 2);
        assert_eq!(page2["sessions"].as_array().unwrap().len(), 1);
        assert!(page2.get("next_offset").is_none() || page2["next_offset"].is_null());
    }

    /// Kind/tree filters must run before pagination. Recent descendants cannot
    /// evict roots from a root page, and clients can hydrate one flattened tree
    /// without loading unrelated child summaries.
    #[actix_web::test]
    async fn list_sessions_filters_roots_and_lazy_tree_children_before_pagination() {
        let temp_dir = tempdir().expect("tempdir");
        bamboo_config::paths::init_bamboo_dir(temp_dir.path().to_path_buf());
        let state = web::Data::new(
            AppState::new(temp_dir.path().to_path_buf())
                .await
                .expect("app state"),
        );

        for id in ["root-a", "root-b", "root-c"] {
            let mut root = Session::new(id, "model");
            state.save_and_cache_session(&mut root).await;
        }

        let mut child_a = Session::new_child("child-a", "root-a", "model", "Child A");
        state.save_and_cache_session(&mut child_a).await;
        let mut child_b = Session::new_child("child-b", "root-b", "model", "Child B");
        state.save_and_cache_session(&mut child_b).await;
        let mut grandchild_a =
            Session::new_child_of("grandchild-a", &child_a, "model", "Grandchild A");
        state.save_and_cache_session(&mut grandchild_a).await;

        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        let root_page: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/sessions?kind=root&limit=2")
                .to_request(),
        )
        .await;
        assert_eq!(root_page["total"], 3);
        assert_eq!(root_page["sessions"].as_array().unwrap().len(), 2);
        assert_eq!(root_page["next_offset"], 2);
        assert!(root_page["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .all(|session| session["kind"] == "root"));

        let all_roots: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/sessions?kind=root&limit=10")
                .to_request(),
        )
        .await;
        let roots = all_roots["sessions"].as_array().unwrap();
        let root_a = roots
            .iter()
            .find(|session| session["id"] == "root-a")
            .expect("root-a summary");
        let root_b = roots
            .iter()
            .find(|session| session["id"] == "root-b")
            .expect("root-b summary");
        let root_c = roots
            .iter()
            .find(|session| session["id"] == "root-c")
            .expect("root-c summary");
        assert_eq!(root_a["subagent_count"], 2);
        assert_eq!(root_b["subagent_count"], 1);
        assert_eq!(root_c["subagent_count"], 0);

        let first_child_page: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/sessions?kind=child&root_session_id=root-a&limit=1")
                .to_request(),
        )
        .await;
        assert_eq!(first_child_page["total"], 2);
        assert_eq!(first_child_page["sessions"].as_array().unwrap().len(), 1);
        assert_eq!(first_child_page["next_offset"], 1);
        assert_eq!(first_child_page["sessions"][0]["root_session_id"], "root-a");
        assert_eq!(first_child_page["sessions"][0]["kind"], "child");
        assert_eq!(first_child_page["sessions"][0]["subagent_count"], 0);

        let second_child_page: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/sessions?kind=child&root_session_id=root-a&limit=1&offset=1")
                .to_request(),
        )
        .await;
        assert_eq!(second_child_page["sessions"].as_array().unwrap().len(), 1);
        assert!(
            second_child_page.get("next_offset").is_none()
                || second_child_page["next_offset"].is_null()
        );

        {
            let mut runners = state.agent_runners.write().await;
            for id in ["grandchild-a", "child-b", "missing-child"] {
                let mut runner = bamboo_engine::AgentRunner::new();
                runner.status = crate::app_state::AgentStatus::Running;
                runners.insert(id.into(), runner);
            }
        }
        for (id, running_children, descendants) in
            [("root-a", 0, 2), ("child-a", 1, 0), ("root-b", 1, 1)]
        {
            let detail: Value = test::call_and_read_body_json(
                &app,
                test::TestRequest::get()
                    .uri(&format!("/api/v1/sessions/{id}"))
                    .to_request(),
            )
            .await;
            assert_eq!(detail["session"]["running_child_count"], running_children);
            assert_eq!(detail["session"]["subagent_count"], descendants);
        }
    }

    #[actix_web::test]
    async fn list_sessions_project_category_paginate_matching_roots() {
        let home = tempdir().unwrap();
        let left_workspace = tempdir().unwrap();
        let right_workspace = tempdir().unwrap();
        let state = web::Data::new(
            Box::pin(AppState::new(home.path().to_path_buf()))
                .await
                .unwrap(),
        );
        let left = state
            .project_store
            .create_with_project_path(
                "Left",
                None,
                left_workspace.path().to_string_lossy(),
                vec![],
            )
            .unwrap()
            .id;
        let right = state
            .project_store
            .create_with_project_path(
                "Right",
                None,
                right_workspace.path().to_string_lossy(),
                vec![],
            )
            .unwrap()
            .id;
        let now = Utc::now();
        let root = |id: &str, project: &ProjectId, category: Option<&str>, age| {
            let mut session = Session::new(id, "model");
            session.set_project_id_meta(project.as_str());
            if let Some(category) = category {
                session
                    .metadata
                    .insert(SESSION_CATEGORY_METADATA_KEY.into(), category.into());
            }
            session.created_at = now - Duration::seconds(age);
            session.updated_at = session.created_at;
            session
        };
        let oldest_match = root("older-match", &left, Some("__new__"), 4);
        let mut child = Session::new_child_of("matching-child", &oldest_match, "model", "Child");
        child.set_project_id_meta(left.as_str());
        for session in [
            root("newest-foreign", &right, Some("__new__"), 0),
            root("different-label", &left, Some("*"), 1),
            root("uncategorized-root", &left, None, 2),
            root("newer-match", &left, Some("__new__"), 3),
            oldest_match,
            child,
        ] {
            state.storage.save_session(&session).await.unwrap();
        }
        let mut runner = bamboo_engine::AgentRunner::new();
        runner.status = crate::app_state::AgentStatus::Running;
        state
            .agent_runners
            .write()
            .await
            .insert("matching-child".into(), runner);

        let app = test::init_service(App::new().app_data(state).configure(configure_routes)).await;
        for (filters, total, offset, next, expected) in [
            ("kind=root", 4, 0, Some(1), "different-label"),
            ("category=__new__&kind=root", 2, 0, Some(1), "newer-match"),
            (
                "category=__new__&kind=root&offset=1",
                2,
                1,
                None,
                "older-match",
            ),
            ("category=%2A", 1, 0, None, "different-label"),
            ("category=%20__new__%20&offset=1", 2, 1, None, "older-match"),
            ("uncategorized=true", 1, 0, None, "uncategorized-root"),
            (
                "kind=child&root_session_id=older-match",
                1,
                0,
                None,
                "matching-child",
            ),
        ] {
            let page: Value = test::call_and_read_body_json(
                &app,
                test::TestRequest::get()
                    .uri(&format!(
                        "/api/v1/sessions?project_id={left}&limit=1&{filters}"
                    ))
                    .to_request(),
            )
            .await;
            assert_eq!(page["total"], total, "{filters}");
            assert_eq!(page["offset"], offset, "{filters}");
            assert_eq!(page["next_offset"].as_u64(), next, "{filters}");
            assert_eq!(page["sessions"].as_array().unwrap().len(), 1, "{filters}");
            assert!(page["features"]
                .as_array()
                .unwrap()
                .contains(&Value::from("sessions.project_category_list.v1")));
            let row = &page["sessions"][0];
            assert_eq!(row["id"], expected, "{filters}");
            assert_eq!(row["project_id"], left.as_str(), "{filters}");
            if expected == "older-match" {
                assert_eq!(row["subagent_count"], 1);
                assert_eq!(row["running_child_count"], 1);
            }
        }
    }

    #[actix_web::test]
    async fn list_sessions_project_category_rejects_invalid_filters() {
        let state = app_state_with_sessions(0).await;
        let app = test::init_service(App::new().app_data(state).configure(configure_routes)).await;
        for filters in [
            "category=Support",
            "uncategorized=true",
            "project_id=left&category=Support&uncategorized=true",
            "project_id=left&category=",
            "project_id=left&category=Support%0A",
            "project_id=bad%20id",
        ] {
            let response = test::call_service(
                &app,
                test::TestRequest::get()
                    .uri(&format!("/api/v1/sessions?{filters}"))
                    .to_request(),
            )
            .await;
            assert_eq!(
                response.status(),
                actix_web::http::StatusCode::BAD_REQUEST,
                "{filters}"
            );
        }
    }

    /// `GET /api/v1/sessions/{id}` on an unknown id must use the canonical
    /// nested error envelope (`{"error": {"message", "type"}}`, matching
    /// `AppError`), not the old flat `{"error": "<string>"}` shape. #251
    /// (finding 2).
    #[actix_web::test]
    async fn get_session_not_found_uses_canonical_error_envelope() {
        let state = app_state_with_sessions(0).await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        let resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/sessions/does-not-exist")
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::NOT_FOUND);

        let body: Value = test::read_body_json(resp).await;
        assert_eq!(body["error"]["type"], "api_error");
        assert_eq!(body["error"]["message"], "Session not found");
        assert_eq!(body["session_id"], "does-not-exist");
    }

    #[actix_web::test]
    async fn session_detail_reports_unavailable_root_authority_instead_of_cached_mode() {
        let temp_dir = tempdir().expect("tempdir");
        bamboo_config::paths::init_bamboo_dir(temp_dir.path().to_path_buf());
        let state = web::Data::new(
            AppState::new(temp_dir.path().to_path_buf())
                .await
                .expect("app state"),
        );
        let mut root = Session::new("root-proof-unavailable", "model");
        root.set_root_orchestration_only(true).unwrap();
        state.storage.save_session(&root).await.unwrap();
        let proof = state
            .session_store
            .sessions_root_dir()
            .join(&root.id)
            .join("root-tool-authority.json");
        tokio::fs::write(&proof, b"{").await.unwrap();

        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let response = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/sessions/root-proof-unavailable")
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), actix_web::http::StatusCode::CONFLICT);
        let body: Value = test::read_body_json(response).await;
        assert_eq!(body["error"]["code"], "session_authority_unavailable");
    }

    #[actix_web::test]
    async fn session_detail_restores_public_active_workflow_but_list_stays_lightweight() {
        let temp_dir = tempdir().expect("tempdir");
        bamboo_config::paths::init_bamboo_dir(temp_dir.path().to_path_buf());
        let state = web::Data::new(
            AppState::new(temp_dir.path().to_path_buf())
                .await
                .expect("app state"),
        );
        let mut session = Session::new("workflow-session", "model");
        session.metadata.insert(
            bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY.to_string(),
            serde_json::json!({
                "id": "review",
                "source": "builtin",
                "revision": 7,
                "kind": "instruction",
                "args": {"focus": "security"},
                "invoked_by": "user",
                "activated_at": "2026-08-21T00:00:00Z",
                "status": "active",
                "context_fingerprint": "sha256:test",
                "dynamic_context": [{
                    "provider_id": "private-provider",
                    "tool": "context",
                    "provenance": "private",
                    "generated_at": "2026-08-21T00:00:00Z",
                    "expires_at": null,
                    "status": "active",
                    "stop_on_failure": false,
                    "content": "secret dynamic provider output"
                }]
            })
            .to_string(),
        );
        session.metadata.insert(
            bamboo_skills::runtime_metadata::SKILL_RUNTIME_SELECTED_CATALOG_KEY.to_string(),
            serde_json::json!([{
                "id": "review",
                "name": "Review changes",
                "description": "Pinned public metadata",
                "kind": "instruction",
                "source": "builtin",
                "revision": 7,
                "version": "3",
                "invocation_policy": {"automatic": true, "explicit": true},
                "argument_schema": {"type": "object"},
                "status": "valid",
                "legacy": false,
                "winner": true
            }])
            .to_string(),
        );
        state.save_and_cache_session(&mut session).await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        let list: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/sessions")
                .to_request(),
        )
        .await;
        assert!(list["sessions"][0].get("active_workflow").is_none());

        let detail: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/sessions/workflow-session")
                .to_request(),
        )
        .await;
        assert_eq!(detail["session"]["active_workflow"]["id"], "review");
        assert_eq!(
            detail["session"]["active_workflow"]["name"],
            "Review changes"
        );
        assert_eq!(detail["session"]["active_workflow"]["source"], "builtin");
        assert_eq!(detail["session"]["active_workflow"]["version"], "3");
        let active = &detail["session"]["active_workflow"];
        assert_eq!(active["kind"], "instruction");
        assert_eq!(active["invoked_by"], "user");
        assert!(active.get("args").is_none());
        assert!(active.get("context_fingerprint").is_none());
        assert!(active.get("dynamic_context").is_none());
        assert!(!detail
            .to_string()
            .contains("secret dynamic provider output"));
    }

    #[actix_web::test]
    async fn session_detail_fails_closed_when_durable_load_fails() {
        let temp_dir = tempdir().expect("tempdir");
        bamboo_config::paths::init_bamboo_dir(temp_dir.path().to_path_buf());
        let state = web::Data::new(
            AppState::new(temp_dir.path().to_path_buf())
                .await
                .expect("app state"),
        );
        let mut session = Session::new("broken-session-detail", "model");
        state.save_and_cache_session(&mut session).await;
        let entry = state
            .session_store
            .get_index_entry("broken-session-detail")
            .await
            .expect("durable index entry");
        let session_json = temp_dir.path().join(entry.rel_path).join("session.json");
        tokio::fs::remove_file(&session_json)
            .await
            .expect("remove durable session file");
        tokio::fs::create_dir(&session_json)
            .await
            .expect("inject unreadable session path");

        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let response = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/sessions/broken-session-detail")
                .to_request(),
        )
        .await;
        assert_eq!(
            response.status(),
            actix_web::http::StatusCode::INTERNAL_SERVER_ERROR
        );
        assert!(response
            .headers()
            .get(actix_web::http::header::ETAG)
            .is_none());
        let body: Value = test::read_body_json(response).await;
        assert_eq!(body["error"]["message"], "Failed to load session detail");
        assert!(!body
            .to_string()
            .contains(&session_json.to_string_lossy()[..]));
    }

    #[actix_web::test]
    async fn session_detail_fails_closed_for_malformed_active_workflow_metadata() {
        let temp_dir = tempdir().expect("tempdir");
        bamboo_config::paths::init_bamboo_dir(temp_dir.path().to_path_buf());
        let state = web::Data::new(
            AppState::new(temp_dir.path().to_path_buf())
                .await
                .expect("app state"),
        );
        let mut session = Session::new("malformed-active-workflow", "model");
        session.metadata.insert(
            bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY.to_string(),
            r#"{"id":"private-id","args":{"api_key":"must-not-echo"}"#.to_string(),
        );
        state.save_and_cache_session(&mut session).await;
        let app = test::init_service(App::new().app_data(state).configure(configure_routes)).await;

        let response = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/sessions/malformed-active-workflow")
                .to_request(),
        )
        .await;
        assert_eq!(
            response.status(),
            actix_web::http::StatusCode::INTERNAL_SERVER_ERROR
        );
        assert!(response
            .headers()
            .get(actix_web::http::header::ETAG)
            .is_none());
        let body: Value = test::read_body_json(response).await;
        assert_eq!(
            body["error"]["message"],
            "Failed to load active Workflow state"
        );
        assert!(!body.to_string().contains("must-not-echo"));
        assert!(!body.to_string().contains("private-id"));
    }
}
