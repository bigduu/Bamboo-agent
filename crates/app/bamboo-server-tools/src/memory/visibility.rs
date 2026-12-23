//! Generic Jiandu reads intentionally include history for owners. Project
//! their typed results here, before model serialization, including links
//! which could otherwise point back to a suppressed row.
use super::{
    DurableMemoryDocument, DurableMemoryStatus, MemoryScope, ResolvedMemoryAccess, ToolError,
};
use bamboo_memory::memory_store::{
    BlobScanReport, DuplicateScanReport, MemoryInspectResult, MemoryQueryResult,
};

pub(super) struct Visibility(Vec<(MemoryScope, String)>);

impl ResolvedMemoryAccess {
    pub(super) async fn visibility(&self) -> Result<Visibility, ToolError> {
        self.store
            .model_suppressed_lessons(self.session.as_deref())
            .await
            .map(Visibility)
            .map_err(|_| ToolError::Execution("Cannot verify memory visibility".into()))
    }
}

impl Visibility {
    pub(super) fn allows(&self, scope: MemoryScope, id: &str) -> bool {
        !self.0.iter().any(|(s, hidden)| *s == scope && hidden == id)
    }

    // Index entries and related IDs have no status. A completed withdrawal
    // no longer has a pending record, so only expose lessons via typed reads.
    fn reference(&self, scope: MemoryScope, id: &str) -> bool {
        !id.trim().starts_with("lesson_") && self.allows(scope, id.trim())
    }

    pub(super) fn inspect(&self, result: &mut MemoryInspectResult) {
        let scope = result.scope;
        result.recent_ids.retain(|id| self.reference(scope, id));
        result.topic_paths.retain(|path| {
            std::path::Path::new(path)
                .file_stem()
                .and_then(|stem| stem.to_str())
                .is_some_and(|id| self.reference(scope, id))
        });
    }

    fn allows_status(&self, scope: MemoryScope, id: &str, status: DurableMemoryStatus) -> bool {
        self.allows(scope, id)
            && (!id.starts_with("lesson_") || status == DurableMemoryStatus::Active)
    }

    pub(super) fn require(
        &self,
        scope: MemoryScope,
        id: &str,
        status: Option<DurableMemoryStatus>,
    ) -> Result<(), ToolError> {
        if self.allows_status(scope, id, status.unwrap_or(DurableMemoryStatus::Active)) {
            Ok(())
        } else {
            Err(unavailable())
        }
    }

    // Unscoped mutation targets are resolved across the authorized Section,
    // Project and Global views. Do not let a hidden record become a source.
    pub(super) fn require_ids<'a>(
        &self,
        ids: impl Iterator<Item = &'a str>,
    ) -> Result<(), ToolError> {
        for id in ids {
            if id.trim().starts_with("lesson_")
                || self.0.iter().any(|(_, hidden)| hidden == id.trim())
            {
                return Err(unavailable());
            }
        }
        Ok(())
    }

    pub(super) fn require_bulk(&self, scope: MemoryScope) -> Result<(), ToolError> {
        if self.0.iter().any(|(s, _)| *s == scope) {
            return Err(unavailable());
        }
        Ok(())
    }

    pub(super) fn document(&self, document: &mut DurableMemoryDocument) -> Result<(), ToolError> {
        let front = &mut document.frontmatter;
        let scope = front.scope;
        self.require(scope, &front.id, Some(front.status))?;
        let relations = &mut front.relations;
        for links in [
            &mut relations.related,
            &mut relations.supersedes,
            &mut relations.contradicted_by,
        ] {
            links.retain(|id| self.reference(scope, id));
        }
        Ok(())
    }

    pub(super) fn query(&self, result: &mut MemoryQueryResult) {
        let before = result.items.len();
        result.items.retain_mut(|item| {
            item.related_ids.retain(|id| self.reference(item.scope, id));
            self.allows_status(item.scope, &item.id, item.status)
        });
        result.returned_count = result.items.len();
        result.matched_count = result
            .matched_count
            .saturating_sub(before - result.returned_count);
        // Cursors are offsets into the original Jiandu result, not this page.
    }

    pub(super) fn blobs(&self, report: &mut BlobScanReport) {
        let before = report.items.len();
        report
            .items
            .retain(|item| self.allows(report.scope, &item.id));
        report.flagged = report.flagged.saturating_sub(before - report.items.len());
    }

    pub(super) fn duplicates(&self, report: &mut DuplicateScanReport) {
        // Similarity is computed for the whole group. A subset would still
        // reveal the masked member's contribution and could be misleading.
        let mut removed = 0;
        report.clusters.retain(|cluster| {
            let keep = cluster
                .members
                .iter()
                .all(|item| self.allows(report.scope, &item.id));
            if !keep {
                removed += cluster.members.len();
            }
            keep
        });
        report.clustered = report.clustered.saturating_sub(removed);
    }
}

fn unavailable() -> ToolError {
    ToolError::Execution("memory not found".into())
}
