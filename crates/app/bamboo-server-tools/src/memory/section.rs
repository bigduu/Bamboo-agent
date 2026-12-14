use bamboo_agent_core::tools::ToolCtx;
use bamboo_domain::ProjectId;
use bamboo_engine::project_context::ProjectContextResolver;
use bamboo_memory::memory_store::SectionId;

use super::MemoryTool;

impl MemoryTool {
    /// Resolve only the current server-owned assignment of a live Root. A
    /// Child shares it when each persisted parent link proves the same Project,
    /// Root, and parent lifetime.
    pub(super) async fn section_for_context(
        &self,
        ctx: &ToolCtx,
        project_id: &ProjectId,
    ) -> Option<SectionId> {
        let projects = self.project_store.as_ref()?;
        let storage = self.session_repo.storage();
        let session_id = ctx.session_id()?;
        let current = ProjectContextResolver::live_memory_root(
            storage.as_ref(),
            project_id,
            session_id,
            ctx.executing_caller_for(session_id),
        )
        .await?;
        let projects = projects.clone();
        let project_id = project_id.clone();
        let project = tokio::task::spawn_blocking(move || projects.get(&project_id))
            .await
            .ok()?
            .ok()?;
        let section = project
            .resolve_root_section(&current, storage.as_ref())
            .await?;
        SectionId::parse(section.id.as_str()).ok()
    }
}
