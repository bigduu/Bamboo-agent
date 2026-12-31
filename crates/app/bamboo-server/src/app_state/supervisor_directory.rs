//! Host-installed authoritative session directory for the Supervisor.
//!
//! Merges two authoritative sources under the caller's verified Supervisor
//! authority: (1) `SupervisorManagementState.links` — roots this Supervisor
//! created, each entry `origin=supervisor_created`; (2) Project-bound sessions
//! the user opened, each entry `origin=user_opened`. Standalone roots created by
//! the Supervisor are also discoverable. Entries carry the persisted progress mirror and the
//! canonical Human UI engagement mark. Observation only: no entry grants
//! followup/loop/attach authority, and no transcript content is exposed.

use std::sync::Arc;

use async_trait::async_trait;
use bamboo_agent_core::tools::{ToolCtx, ToolError};
use bamboo_domain::{ResultContext, Storage, SupervisorManagementState, MAX_SUPERVISOR_LINKS};
use bamboo_server_tools::session_control::directory::{
    directory_page, directory_query, SessionDirectoryEntry, SessionDirectoryOrigin,
    SupervisorDirectoryPage, SupervisorDirectoryPort, SupervisorDirectoryRequest,
};
use bamboo_storage::SessionStoreV2;
use serde::{Deserialize, Serialize};

pub struct SupervisorSessionDirectory {
    storage: Arc<dyn Storage>,
    session_store: Arc<SessionStoreV2>,
}

impl SupervisorSessionDirectory {
    pub fn new(storage: Arc<dyn Storage>, session_store: Arc<SessionStoreV2>) -> Self {
        Self {
            storage,
            session_store,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DirectoryCursor {
    version: u8,
    incarnation: uuid::Uuid,
    scope_revision: u64,
    query: Option<String>,
    limit: usize,
    after: String,
}

/// Caller authority snapshot: same contract as session_inspector's
/// SupervisorSessionDiscovery, kept local because that helper is private.
struct CallerAuthority {
    session_id: String,
    reference: bamboo_domain::SupervisorReference,
    scope_revision: u64,
    state: Option<SupervisorManagementState>,
}

impl SupervisorSessionDirectory {
    async fn caller_authority(&self, ctx: &ToolCtx) -> Result<CallerAuthority, ToolError> {
        let id = ctx.session_id().ok_or_else(|| {
            ToolError::execution("session_directory_authority_required: original authorized caller identity is required")
        })?;
        let observation = ctx
            .executing_supervisor_for(id)
            .ok_or_else(|| {
                ToolError::execution("session_directory_authority_required: original authorized caller identity is required")
            })?;
        let reference = observation.supervisor_reference();
        let session = self
            .storage
            .load_root_authority(id)
            .await.map_err_context("session_directory_authority_unavailable", ToolError::Execution)?
            .ok_or_else(|| {
                ToolError::execution("session_directory_authority_required: original authorized caller identity is required")
            })?;
        ToolError::fail_if(
            bamboo_agent_core::tools::ExecutingSupervisorObservation::capture_from_executing_session(
                &session,
            ) != Some(observation),
            "session_directory_authority_required: original authorized caller identity is required",
        )?;
        let state = session.supervisor_management.clone();
        if let Some(state) = &state {
            state.validate(reference.incarnation_id).map_err_context(
                "session_directory_authority_unavailable",
                ToolError::Execution,
            )?;
        }
        Ok(CallerAuthority {
            session_id: reference.session_id.clone(),
            reference,
            scope_revision: state.as_ref().map_or(0, |state| state.revision),
            state,
        })
    }

    async fn collect_entries(
        &self,
        caller: &CallerAuthority,
        query: Option<&str>,
    ) -> Result<Vec<SessionDirectoryEntry>, ToolError> {
        let mut entries: Vec<SessionDirectoryEntry> = Vec::new();
        let state = caller.state.as_ref();
        if let Some(state) = state {
            ToolError::fail_if(
                state.links.len() > MAX_SUPERVISOR_LINKS,
                "session_directory_authority_unavailable: management link capacity exceeded",
            )?;
        }
        // Scope follows the current-user authority contract: the canonical
        // Supervisor manages every Project/Session in this user's domain by
        // default. The legacy `allowed_projects` list is compatibility
        // metadata only (scope reports `legacy_scope_is_authorization=false`);
        // an empty legacy list must not empty the directory.
        //
        // Single index scan is the source of entry metadata. Creation
        // provenance comes from the durable origin mark minted by the Host
        // creation route, never from management-link membership: `create`
        // deliberately attaches no link, and attaching an existing user
        // session must not relabel its origin.
        for index in self.session_store.list_index_entries().await {
            if index.parent_session_id.is_some() || index.id == caller.session_id {
                continue;
            }
            let supervisor_created = index.session_origin.as_deref() == Some("supervisor_created");
            if index.project_id.is_none() && !supervisor_created {
                continue;
            }
            let link = state.and_then(|state| state.links.get(&index.id));
            if let Some(link) = link {
                // A retained link must still match the target's CURRENT row:
                // a moved Project or a reborn id fences the whole entry.
                if index.project_id.as_deref() != Some(link.target_project_id.as_str())
                    || index.created_at != link.target_created_at
                {
                    continue;
                }
            }
            if let Some(query) = query {
                let id_match = index.id.to_lowercase().contains(query);
                let project_match = index
                    .project_id
                    .as_deref()
                    .unwrap_or_default()
                    .to_lowercase()
                    .contains(query);
                let title_match = index.title.to_lowercase().contains(query);
                if !id_match && !project_match && !title_match {
                    continue;
                }
            }
            entries.push(entry_from_index(
                index,
                if supervisor_created {
                    SessionDirectoryOrigin::SupervisorCreated
                } else {
                    SessionDirectoryOrigin::UserOpened
                },
                link.is_some_and(|link| link.enabled),
            ));
        }
        entries.sort_by(|a, b| a.session_id.cmp(&b.session_id));
        entries.dedup_by(|a, b| a.session_id == b.session_id);
        Ok(entries)
    }
}

fn entry_from_index(
    index: bamboo_storage::SessionIndexEntry,
    origin: SessionDirectoryOrigin,
    linked: bool,
) -> SessionDirectoryEntry {
    SessionDirectoryEntry {
        session_id: index.id,
        origin,
        linked,
        project_id: index.project_id,
        title: index.title.chars().take(256).collect(),
        created_at: index.created_at,
        last_activity_at: index.last_activity_at,
        last_run_status: index.last_run_status.unwrap_or_else(|| "unknown".into()),
        has_pending_question: index.has_pending_question,
        last_human_input: index.last_human_input,
    }
}

#[async_trait]
impl SupervisorDirectoryPort for SupervisorSessionDirectory {
    async fn directory(
        &self,
        ctx: &ToolCtx,
        request: SupervisorDirectoryRequest,
    ) -> Result<SupervisorDirectoryPage, ToolError> {
        request.validate()?;
        let caller = self.caller_authority(ctx).await?;
        let (query, limit) = directory_query(request.query.as_deref(), request.limit);
        let malformed = |part: &str| {
            ToolError::invalid_arguments(format!(
                "session_directory_invalid_request: malformed {part}"
            ))
        };
        let stale = |reason: &str| {
            ToolError::execution(format!("session_directory_cursor_stale: {reason}"))
        };
        let after = request
            .cursor
            .as_ref()
            .map(|value| {
                let cursor: DirectoryCursor =
                    serde_json::from_str(value).map_err(|_| malformed("directory cursor"))?;
                if cursor.version != 1
                    || cursor.incarnation != caller.reference.incarnation_id
                    || cursor.scope_revision != caller.scope_revision
                    || cursor.query != query
                    || cursor.limit != limit
                {
                    return Err(stale("caller scope or query changed; start a new page"));
                }
                bamboo_domain::validate_supervisor_target_id(&cursor.after)
                    .map_err(|_| malformed("cursor target"))?;
                Ok(cursor.after)
            })
            .transpose()?;

        let entries = self.collect_entries(&caller, query.as_deref()).await?;
        let (page, next_after) =
            directory_page(entries, after.as_deref(), limit, |entry| &entry.session_id)
                .ok_or_else(|| stale("cursor target is no longer in the current scope"))?;
        let next_cursor = if let Some(after) = next_after {
            let value = serde_json::to_string(&DirectoryCursor {
                version: 1,
                incarnation: caller.reference.incarnation_id,
                scope_revision: caller.scope_revision,
                query,
                limit,
                after,
            })
            .map_err_context(
                "session_directory_authority_unavailable",
                ToolError::Execution,
            )?;
            Some(value)
        } else {
            None
        };
        Ok(SupervisorDirectoryPage {
            caller_session_id: caller.session_id,
            scope_revision: caller.scope_revision,
            entries: page,
            next_cursor,
        })
    }
}
