//! Exact adopted Project source through the configured native Jiandu root.
use super::{Error, Principal, Result, TicketApplication};
use bamboo_domain::ResultContext;
use bamboo_memory::memory_store::{MemoryStore, ProjectMemoryRead};
use bamboo_tickets::{Health, InspectOptions, TicketKind};
use std::collections::BTreeSet;

impl crate::app_state::AppState {
    /// Host Rust seam, with no model/HTTP retrieval grant or source adoption.
    pub async fn read_work_memory_source(
        &self,
        work_id: &str,
        memory_id: &str,
    ) -> Result<ProjectMemoryRead> {
        self.tickets
            .read_adopted_memory_source(&self.memory_store, work_id, memory_id)
            .await
    }
}

impl TicketApplication {
    async fn read_adopted_memory_source(
        &self,
        memory: &MemoryStore,
        work_id: &str,
        memory_id: &str,
    ) -> Result<ProjectMemoryRead> {
        if memory_id.is_empty() || memory_id.len() > 256 {
            return Err(Error::denied("invalid memory source selector"));
        }
        let (service, authority) = self.authority(Principal::Runtime).await?;
        Error::unavailable_if(
            service.health() != Health::Writable,
            "current Work source authority unavailable",
        )?;
        let (commit, snapshot) = service.published()?;
        service.work_inspect_sections(
            &authority,
            &[work_id.into()],
            &InspectOptions {
                sections: BTreeSet::new(),
                depth: 0,
                budget_bytes: 65_536,
                fixed_commit: Some(commit.clone()),
            },
        )?;
        let work = snapshot
            .tickets
            .get(work_id)
            .filter(|work| work.kind == TicketKind::Work)
            .ok_or_else(|| Error::denied("Work source scope denied"))?;
        let project = snapshot
            .project
            .links
            .get(work_id)
            .ok_or_else(|| Error::denied("Work has no authorized Project"))?;
        let context = snapshot
            .project
            .work_contexts
            .get(work_id)
            .and_then(|hash| snapshot.project.contexts.get(hash))
            .filter(|context| {
                &context.project_id == project
                    && context.contract_revision == work.contract_revision
            })
            .ok_or_else(|| Error::denied("Work needs a current adopted Project context"))?;
        self.validate_project_context(project, Some(context), false)?;
        let key = format!("jiandu:project:{project}:memory:{memory_id}");
        let version = context.sources.get(&key).ok_or_else(|| {
            Error::blocked("Jiandu source is not explicitly adopted by this Work")
        })?;
        let read = memory
            .read_project_source_read_only(project, memory_id, version)
            .await
            .map_err_context(
                "Jiandu source read unavailable",
                Error::AuthorityUnavailable,
            )?;
        let (current, _) = self.authority(Principal::Runtime).await?;
        if current.health() != Health::Writable || current.published_commit()? != commit {
            return Err(Error::RevisionConflict);
        }
        self.validate_project_context(project, Some(context), false)?;
        Ok(read)
    }
}
