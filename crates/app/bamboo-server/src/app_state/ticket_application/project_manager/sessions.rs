use super::*;

use bamboo_server_tools::session_inspector::visible_dialogue_page;
use std::io::ErrorKind;

const MAX_SESSION_PAGE_SIZE: usize = 20;
const MAX_SESSION_QUERY_CHARS: usize = 128;

impl TicketApplication {
    pub(super) async fn list_project_manager_sessions(
        &self,
        caller: &SessionCallerReference,
        project_id: &ProjectId,
        query: Option<String>,
        cursor: Option<ManagerSessionCursor>,
        limit: Option<usize>,
    ) -> Result<Value> {
        let limit = session_page_size(limit)?;
        let query = query.as_deref().map(str::trim).unwrap_or_default();
        if query.chars().count() > MAX_SESSION_QUERY_CHARS {
            return Err(Error::InvalidTransition("Session query is too long".into()));
        }
        let query = query.to_lowercase();
        if let Some(cursor) = &cursor {
            validate_session_target(&cursor.session_id)?;
        }
        if self
            .storage
            .find_host_session_scope(caller)
            .await?
            .is_some()
        {
            return Err(Error::ScopeDenied(
                "Project Session history requires local Project authority".into(),
            ));
        }

        let host = self.managed_work_host.get().ok_or_else(|| {
            Error::AuthorityUnavailable("Project Session Host is unavailable".into())
        })?;
        let store = &host.creator.store;
        if cursor.is_none() {
            store.refresh_session_list_snapshot().await?;
        }
        let candidate_limit = MAX_SESSION_PAGE_SIZE + 1;
        let mut after = cursor;
        let mut targets = Vec::with_capacity(limit);
        let has_more = 'scan: loop {
            let entries = store
                .recent_index_entries_matching(candidate_limit, |entry| {
                    entry.kind == SessionKind::Root
                        && entry.project_id.as_deref() == Some(project_id.as_str())
                        && entry.id != caller.session_id
                        && after.as_ref().is_none_or(|cursor| {
                            entry.updated_at < cursor.updated_at
                                || (entry.updated_at == cursor.updated_at
                                    && entry.id > cursor.session_id)
                        })
                        && (query.is_empty()
                            || entry.id.to_lowercase().contains(&query)
                            || entry.title.to_lowercase().contains(&query))
                })
                .await;
            let exhausted = entries.len() < candidate_limit;
            for entry in entries {
                let position = ManagerSessionCursor {
                    updated_at: entry.updated_at,
                    session_id: entry.id,
                };
                match self
                    .storage
                    .load_same_project_root_peer(caller, &position.session_id)
                    .await
                {
                    Ok(session) if session.created_at == entry.created_at => {
                        if targets.len() == limit {
                            break 'scan true;
                        }
                        targets.push((position.clone(), session));
                    }
                    Ok(_) => {}
                    Err(error)
                        if matches!(
                            error.kind(),
                            ErrorKind::PermissionDenied | ErrorKind::NotFound
                        ) => {}
                    Err(_) => {
                        return Err(Error::AuthorityUnavailable(
                            "Project Session directory is unavailable".into(),
                        ));
                    }
                }
                after = Some(position);
            }
            if exhausted {
                break false;
            }
        };
        // Only canonical, returned rows can become a model-facing cursor.
        let next_session_cursor = targets
            .last()
            .filter(|_| has_more)
            .map(|(position, _)| position);
        let project = self.verify_project_manager(caller).await?;
        let mut sessions = Vec::with_capacity(targets.len());
        for (_, session) in &targets {
            sessions.push(session_summary(&project, session, self.storage.as_ref()).await);
        }
        Ok(json!({
            "project_id": project.id,
            "sessions": sessions,
            "next_session_cursor": next_session_cursor,
        }))
    }

    pub(super) async fn read_project_manager_session(
        &self,
        caller: &SessionCallerReference,
        session_id: &str,
        offset: Option<usize>,
        limit: Option<usize>,
    ) -> Result<Value> {
        let limit = session_page_size(limit)?;
        validate_session_target(session_id)?;
        let session = self
            .storage
            .load_same_project_root_history(caller, session_id)
            .await
            .map_err(|_| Error::ScopeDenied("Project Session is unavailable".into()))?;
        let project = self.verify_project_manager(caller).await?;
        Ok(json!({
            "session": session_summary(&project, &session, self.storage.as_ref()).await,
            "history": visible_dialogue_page(&session, offset, Some(limit)),
        }))
    }
}

fn session_page_size(limit: Option<usize>) -> Result<usize> {
    let limit = limit.unwrap_or(MAX_SESSION_PAGE_SIZE);
    if !(1..=MAX_SESSION_PAGE_SIZE).contains(&limit) {
        return Err(Error::InvalidTransition(
            "Session page limit must be between 1 and 20".into(),
        ));
    }
    Ok(limit)
}

fn validate_session_target(id: &str) -> Result<()> {
    bamboo_domain::validate_supervisor_target_id(id)
        .map_err(|_| Error::InvalidTransition("Invalid Project Session ID".into()))
}

async fn session_summary(
    project: &ProjectManifest,
    session: &Session,
    storage: &dyn Storage,
) -> Value {
    json!({
        "session_id": session.id,
        "title": session.title.chars().take(256).collect::<String>(),
        "section": project.resolve_root_section(session, storage).await.map(|section| json!({
            "id": section.id,
            "name": section.name,
        })),
        "created_at": session.created_at,
        "updated_at": session.updated_at,
        "last_persisted_run_status": session.last_run_status(),
        "has_pending_question": session.has_pending_question(),
    })
}
