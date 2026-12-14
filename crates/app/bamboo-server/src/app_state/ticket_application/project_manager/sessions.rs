use super::*;
use bamboo_orchestration::managed_session::project_worker::{
    agenda::{WorkerAction, WorkerAgenda},
    progress,
};
use bamboo_orchestration::supervision::ObservedWrites;
use bamboo_orchestration::worker_matching::{assess, Route};

use bamboo_server_tools::session_inspector::visible_dialogue_page;
use std::io::ErrorKind;

// One verified snapshot for links and matching. A missing ledger must not hide Sessions.
type TicketPage = tokio::sync::OnceCell<Option<Snapshot>>;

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
        let tickets = TicketPage::new();
        let mut sessions = Vec::with_capacity(targets.len());
        let mut writes = Vec::new();
        let manager = self
            .storage
            .load_session(&caller.session_id)
            .await?
            .filter(|manager| caller.matches_session(manager))
            .ok_or_else(|| Error::ScopeDenied("Project Manager Session changed".into()))?;
        let board = tickets
            .get_or_init(|| async {
                let (service, _) = self.authority(coordinator()).await.ok()?;
                Some(service.published().ok()?.1)
            })
            .await
            .as_ref();
        let preview = board
            .map(|snapshot| bamboo_orchestration::batch::project_candidates(snapshot, &project.id))
            .unwrap_or_default();
        let mut batch = bamboo_orchestration::batch::Batch::project(&preview);
        let mut actions = Vec::new();
        for (_, session) in &targets {
            let (row, action) = self
                .session_summary(caller, &project, session, &tickets)
                .await;
            if let Some(action) = action {
                actions.push((sessions.len(), session.id.as_str(), action));
            }
            collect_writes(&mut writes, &sessions, session);
            sessions.push(row);
        }
        annotate_conflicts(&mut sessions, &writes);
        for ((_, session), row) in targets.iter().zip(&mut sessions) {
            let route = serde_json::from_value::<Route>(row["worker_match"]["route"].clone())
                .unwrap_or(Route::Blocked);
            let profile =
                bamboo_engine::session_app::child_session::named_profile::named_profile_tool_names(
                    session,
                );
            let route = if row.get("coordinate_writes_with").is_some() {
                Route::Blocked
            } else if route == Route::ContinueAssignment
                && session
                    .workspace_path_meta()
                    .or_else(|| session.workspace.clone())
                    != manager
                        .workspace_path_meta()
                        .or_else(|| manager.workspace.clone())
            {
                Route::WorkspaceChanged
            } else if route == Route::ContinueAssignment && profile.is_err() {
                Route::CheckTools
            } else {
                route
            };
            row["worker_match"] = json!(batch.consider(
                session,
                route,
                profile.as_ref().ok().and_then(|p| p.as_deref())
            ));
        }
        let current = self.verify_project_manager(caller).await?;
        if current.id != project.id || current.revision != project.revision {
            return Err(Error::RevisionConflict);
        }
        Ok(json!({
            "project_id": project.id,
            "sessions": sessions,
            "worker_agenda": WorkerAgenda::decide(actions),
            "assignments": board.map(|s| batch.ticket_suggestions(s)).unwrap_or_default(),
            "board_seq": board.map(|s| s.seq),
            "next_session_cursor": next_session_cursor,
        }))
    }

    /// Read selected conversations in request order. Keep at most one full
    /// history in memory and apply the same visibility filter as read_session.
    pub(super) async fn inspect_project_sessions(
        &self,
        caller: &SessionCallerReference,
        project: &ProjectManifest,
        ids: Vec<String>,
    ) -> Result<Value> {
        use bamboo_orchestration::managed_session::project_worker::MAX_FOLLOWUPS;
        if !(1..=MAX_FOLLOWUPS).contains(&ids.len()) {
            return Err(Error::InvalidTransition(format!(
                "Provide 1 to {MAX_FOLLOWUPS} Project Session IDs"
            )));
        }
        let tickets = TicketPage::new();
        let mut sessions = Vec::with_capacity(ids.len());
        let mut repeats = Vec::new();
        let mut writes = Vec::new();
        let mut actions = Vec::new();
        for (index, id) in ids.iter().enumerate() {
            // A repeated ID must not sample another run during the same inspection.
            if let Some(previous) = ids[..index].iter().position(|other| other == id) {
                repeats.push((index, previous));
                sessions.push(Value::Null);
                continue;
            }
            if validate_session_target(id).is_err() {
                sessions.push(json!({"index":index,"available":false,"code":"invalid_session_id"}));
                continue;
            }
            let Ok(session) = self
                .storage
                .load_same_project_root_history(caller, id)
                .await
            else {
                sessions.push(json!({"index":index,"session_id":id,"available":false,"code":"target_unavailable"}));
                continue;
            };
            let (mut row, action) = self
                .session_summary(caller, project, &session, &tickets)
                .await;
            if let Some(action) = action {
                actions.push((index, id.as_str(), action));
            }
            row["index"] = json!(index);
            row["available"] = json!(true);
            row["latest_visible_message"] =
                visible_dialogue_page(&session, None, Some(1))["messages"][0].clone();
            collect_writes(&mut writes, &sessions, &session);
            sessions.push(row);
        }
        annotate_conflicts(&mut sessions, &writes);
        for (index, original) in repeats {
            sessions[index] = sessions[original].clone();
            sessions[index]["index"] = json!(index);
        }
        let current = self.verify_project_manager(caller).await?;
        if current.id != project.id || current.revision != project.revision {
            return Err(Error::ScopeDenied("Project Manager binding changed".into()));
        }
        Ok(json!({
            "project_id":project.id, "sessions":sessions,
            "worker_agenda": WorkerAgenda::decide(actions),
            "note":"These are current observations and bounded dialogue excerpts. A prior message or a completed run alone cannot verify the requested deliverable."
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
            "session": self.session_summary(caller, &project, &session, &TicketPage::new()).await.0,
            "history": visible_dialogue_page(&session, offset, Some(limit)),
        }))
    }
}

fn collect_writes(
    writes: &mut Vec<(usize, String, ObservedWrites)>,
    rows: &[Value],
    session: &Session,
) {
    if let Some(evidence) = ObservedWrites::current(session) {
        writes.push((rows.len(), session.id.clone(), evidence));
    }
}

fn annotate_conflicts(rows: &mut [Value], writes: &[(usize, String, ObservedWrites)]) {
    for (index, id, current) in writes {
        let mut conflicts = Vec::new();
        for (_, other_id, other) in writes {
            if other_id != id && !conflicts.contains(&other_id) && current.overlaps(other) {
                conflicts.push(other_id);
                if conflicts.len() == 4 {
                    break;
                }
            }
        }
        if !conflicts.is_empty() {
            rows[*index]["coordinate_writes_with"] = json!(conflicts);
        }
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

pub(super) fn validate_session_target(id: &str) -> Result<()> {
    bamboo_domain::validate_supervisor_target_id(id)
        .map_err(|_| Error::InvalidTransition("Invalid Project Session ID".into()))
}

impl TicketApplication {
    async fn session_summary(
        &self,
        caller: &SessionCallerReference,
        project: &ProjectManifest,
        session: &Session,
        tickets: &TicketPage,
    ) -> (Value, Option<WorkerAction>) {
        let reference = match self.project_work_host() {
            Ok(host) => followups::admitted_worker_reference(host, caller, project, session).await,
            Err(_) => Err("host_unavailable"),
        };
        let running_run_id = if reference.is_ok() {
            self.project_worker_run(session).await
        } else {
            None
        };
        let wait_condition = reference.as_ref().ok().and_then(|_| {
            progress::condition(caller, &project.id, session, running_run_id.as_deref())
        });
        let pending_input = reference
            .as_ref()
            .ok()
            .and_then(|_| progress::pending_input(session));
        let reference = reference.and_then(|reference| {
            if let Some(reason) =
                bamboo_domain::session::inbox::ProjectWorkerInstruction::admission_blocker(session)
            {
                return Err(reason);
            }
            Ok(reference)
        });
        let ticket_link = if session
            .metadata
            .contains_key(ticket_runtime::TICKET_DISPATCH_KEY)
        {
            tickets
                .get_or_init(|| async {
                    let (service, _) = self.authority(coordinator()).await.ok()?;
                    Some(service.published().ok()?.1)
                })
                .await
                .as_ref()
                .and_then(|snapshot| links::project_link(snapshot, &project.id, session))
        } else {
            None
        };
        let route = match &reference {
            Err("tracked_work") => Route::InspectTicket,
            Err("workspace_changed") => Route::WorkspaceChanged,
            Err("parked_for_update" | "awaiting_response") => Route::Blocked,
            Err(_) => Route::OutsideScope,
            Ok(_) if running_run_id.is_some() => Route::Busy,
            Ok(_) => {
                let backlog = match self.project_work_host() {
                    Ok(host) => host
                        .creator
                        .messenger
                        .inbox()
                        .inspect(&session.id)
                        .await
                        .ok(),
                    Err(_) => None,
                };
                match backlog {
                    Some(queue) if queue.pending == 0 && queue.claimed == 0 => {
                        Route::ContinueAssignment
                    }
                    Some(_) => Route::Busy,
                    None => Route::VerifyOwner,
                }
            }
        };
        let action = wait_condition
            .as_ref()
            .map(|_| WorkerAction::observe(session, running_run_id.as_deref()));
        let row = json!({
            "worker_match": assess(session, route, None, None),
            "intervention": bamboo_orchestration::supervision::intervention(session, Default::default(), chrono::Utc::now()),
            "ticket_link": ticket_link,
            "orchestration":bamboo_orchestration::status::bounded_wait(session, chrono::Utc::now()),
            "scoped_action_v2": action.zip(wait_condition.as_ref()).map(|(action,condition)|bamboo_orchestration::scoped_actions::worker(caller,&project.id,session,action,&condition.target,chrono::Utc::now())),
            "next_action": action.map(WorkerAction::as_str),
            "wait_condition": wait_condition,
            "pending_input": pending_input.map(|kind| json!({
                "kind":kind, "action":"open_session", "session_id":session.id,
                "responsible":"authorized_session_user", "resume":"inspect_sessions_after_change"
            })),
            "followup_ref": reference.as_ref().ok(),
            "followup_blocker": reference.as_ref().err(),
            "running_run_id": running_run_id,
            "session_id": session.id,
            "title": session.title.chars().take(256).collect::<String>(),
            "section": project.resolve_root_section(session, self.storage.as_ref()).await.map(|section| json!({
                "id": section.id,
                "name": section.name,
            })),
            "created_at": session.created_at,
            "updated_at": session.updated_at,
            "last_persisted_run_status": session.last_run_status(),
            "has_pending_question": session.has_pending_question(),
        });
        (row, action)
    }
}
