//! Search the committed text visible in the Host's Session navigation.

use std::collections::{HashMap, HashSet};
use std::io;

use actix_web::{http::StatusCode, web, HttpResponse};
use bamboo_domain::{ProjectId, Role, Session, SessionKind};
use bamboo_storage::{
    local_chat::DELEGATION_LINEAGE_ORIGIN, search_index::visible_message_preview, SessionIndexEntry,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::{
    app_state::AppState,
    error::{json_error, AppError},
};

const DEFAULT_LIMIT: usize = 20;
const MAX_LIMIT: usize = 50;
const MAX_QUERY_CHARS: usize = 256;
const MAX_SEARCH_BODY_BYTES: usize = 4096;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ContentSearchRequest {
    query: String,
    project_id: Option<ProjectId>,
    session_id: Option<String>,
    limit: Option<usize>,
}

#[derive(Clone, Serialize)]
struct SearchSession {
    session_id: String,
    root_session_id: String,
    parent_session_id: Option<String>,
    session_kind: SessionKind,
    session_title: String,
    project_id: Option<String>,
}

#[derive(Serialize)]
struct ContentMatch {
    #[serde(flatten)]
    session: SearchSession,
    message_id: String,
    role: Role,
    created_at: DateTime<Utc>,
    content_preview: String,
}

#[derive(Serialize)]
struct ContentSearchResponse {
    matches: Vec<ContentMatch>,
    limit: usize,
}

pub(crate) fn resource() -> actix_web::Resource {
    web::resource("/sessions/content/search")
        .app_data(web::JsonConfig::default().limit(MAX_SEARCH_BODY_BYTES))
        .route(web::post().to(handler))
}

async fn handler(
    state: web::Data<AppState>,
    request: web::Json<ContentSearchRequest>,
) -> Result<HttpResponse, AppError> {
    let request = request.into_inner();
    let query = request.query.trim();
    if query.is_empty() || query.chars().take(MAX_QUERY_CHARS + 1).count() > MAX_QUERY_CHARS {
        return Err(AppError::BadRequest(
            "query must contain 1 to 256 characters".into(),
        ));
    }
    let limit = request.limit.unwrap_or(DEFAULT_LIMIT);
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Err(AppError::BadRequest(
            "limit must be between 1 and 50".into(),
        ));
    }

    let session_id = request.session_id.as_deref();
    let project_id = request.project_id.as_ref().map(ProjectId::as_str);
    let entries = state.session_store.session_list_snapshot().await;
    let visible_roots: HashSet<_> = entries
        .iter()
        .filter(|entry| entry.kind == SessionKind::Root && listed(entry))
        .map(|entry| entry.id.as_str())
        .collect();
    let allowed_sessions: HashSet<_> = entries
        .iter()
        .filter(|entry| {
            listed(entry)
                && (entry.kind == SessionKind::Root
                    || visible_roots.contains(entry.root_session_id.as_str()))
                && project_id
                    .is_none_or(|id| entry.project_id.as_deref().map(str::trim) == Some(id))
                && session_id.is_none_or(|id| entry.id == id)
        })
        .map(|entry| entry.id.clone())
        .collect();

    // Local text chats do not belong to Projects. Exact search of an Actor
    // must not fall through to a search of unrelated local conversations.
    let include_local = project_id.is_none()
        && match session_id {
            Some(id) => state.local_chats.contains(id).await,
            None => true,
        };
    if session_id.is_some() && allowed_sessions.is_empty() && !include_local {
        return Err(AppError::NotFound("Session in search scope".into()));
    }

    let actor_search = search_actors(
        &state,
        query,
        allowed_sessions,
        &visible_roots,
        project_id,
        limit,
    );
    let local_search = async {
        if include_local {
            search_local(&state, query, request.session_id, limit).await
        } else {
            Ok(Vec::new())
        }
    };
    let (actors, local) = match tokio::try_join!(actor_search, local_search) {
        Ok(results) => results,
        Err(error) => {
            tracing::warn!(%error, "could not read Session search indexes");
            return Ok(json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Session content search is unavailable",
            ));
        }
    };
    let mut matches = actors;
    matches.extend(local);
    matches.sort_by(|a, b| {
        b.created_at
            .cmp(&a.created_at)
            .then_with(|| a.session.session_id.cmp(&b.session.session_id))
            .then_with(|| a.message_id.cmp(&b.message_id))
    });
    matches.truncate(limit);

    Ok(HttpResponse::Ok().json(ContentSearchResponse { matches, limit }))
}

fn listed(entry: &SessionIndexEntry) -> bool {
    entry.session_origin.as_deref() != Some(DELEGATION_LINEAGE_ORIGIN)
}

async fn search_actors(
    state: &AppState,
    query: &str,
    allowed_sessions: HashSet<String>,
    visible_roots: &HashSet<&str>,
    project_id: Option<&str>,
    limit: usize,
) -> io::Result<Vec<ContentMatch>> {
    let indexed = state
        .session_store
        .search_index()
        .search_visible_message_candidates(query.to_owned(), allowed_sessions, limit * 4)
        .await?;
    let mut by_session = HashMap::<_, Vec<_>>::new();
    for (rank, hit) in indexed.iter().enumerate() {
        by_session
            .entry(hit.session_id.as_str())
            .or_default()
            .push((rank, hit));
    }
    let mut verified = HashMap::new();
    let mut matches = Vec::new();
    for (rank, hit) in indexed.iter().enumerate() {
        if let Some(group) = by_session.remove(hit.session_id.as_str()) {
            // A full save can replace Main before the search worker observes
            // its new revision. Read the canonical history once for each
            // candidate Session and keep only its verified match previews.
            if let Some(session) = state.storage.load_session(&hit.session_id).await? {
                let current_project = session.project_id_meta().map(|id| id.trim().to_owned());
                if actor_in_scope(
                    &session,
                    current_project.as_deref(),
                    visible_roots,
                    project_id,
                ) {
                    let navigation = actor_session(&session, current_project);
                    verified.extend(group.into_iter().filter_map(|(rank, candidate)| {
                        let message = session.messages.get(candidate.message_index)?;
                        if message.id != candidate.message_id {
                            return None;
                        }
                        let content_preview = visible_message_preview(message, query)?;
                        Some((
                            rank,
                            ContentMatch {
                                session: navigation.clone(),
                                message_id: message.id.clone(),
                                role: message.role.clone(),
                                created_at: message.created_at,
                                content_preview,
                            },
                        ))
                    }));
                }
            }
        }
        if let Some(hit) = verified.remove(&rank) {
            matches.push(hit);
            if matches.len() == limit {
                break;
            }
        }
    }
    Ok(matches)
}

fn actor_in_scope(
    session: &Session,
    current_project: Option<&str>,
    visible_roots: &HashSet<&str>,
    project_id: Option<&str>,
) -> bool {
    session
        .metadata
        .get("session.origin.v1")
        .map(String::as_str)
        != Some(DELEGATION_LINEAGE_ORIGIN)
        && (session.kind == SessionKind::Root
            || visible_roots.contains(session.root_session_id.as_str()))
        && project_id.is_none_or(|id| current_project == Some(id))
}

fn actor_session(session: &Session, project_id: Option<String>) -> SearchSession {
    SearchSession {
        root_session_id: if session.kind == SessionKind::Root {
            session.id.clone()
        } else {
            session.root_session_id.clone()
        },
        session_id: session.id.clone(),
        parent_session_id: session.parent_session_id.clone(),
        session_kind: session.kind,
        session_title: session.title.clone(),
        project_id,
    }
}

async fn search_local(
    state: &AppState,
    query: &str,
    session_id: Option<String>,
    limit: usize,
) -> io::Result<Vec<ContentMatch>> {
    let hits = state
        .local_chats
        .search_messages(query.to_owned(), session_id, limit)
        .await?;
    if hits.is_empty() {
        return Ok(Vec::new());
    }
    let titles: HashMap<_, _> = state
        .local_chats
        .list()
        .await
        .into_iter()
        .map(|entry| (entry.id, entry.title))
        .collect();
    Ok(hits
        .into_iter()
        .filter_map(|hit| {
            let title = titles.get(&hit.session_id)?;
            Some(ContentMatch {
                session: SearchSession {
                    root_session_id: hit.session_id.clone(),
                    session_id: hit.session_id,
                    parent_session_id: None,
                    session_kind: SessionKind::Root,
                    session_title: title.clone(),
                    project_id: None,
                },
                message_id: hit.message_id,
                role: hit.role,
                created_at: hit.created_at,
                content_preview: hit.content_preview,
            })
        })
        .collect())
}
