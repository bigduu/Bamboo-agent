//! Similarity search and bounded maintenance scans.

use super::*;

fn scan_limit(options: Option<args::MemoryActionOptions>) -> usize {
    options.and_then(|o| o.limit).unwrap_or(20).clamp(1, 200)
}

impl MemoryTool {
    pub(super) async fn find_duplicates(
        &self,
        ctx: &ToolCtx,
        request: args::FindDuplicates,
    ) -> Result<ToolResult, ToolError> {
        let args::FindDuplicates {
            scope,
            title,
            content,
            r#type,
            tags,
            keywords,
            entities,
            project_key,
            options,
        } = request;
        let scope =
            Self::durable_scope(Some(&scope), "find_duplicates supports durable scopes only")?;
        let r#type = r#type.as_deref().map(Self::parse_type).transpose()?;
        let memory_access = self
            .resolve_memory_access(project_key.as_deref(), ctx, Some(scope))
            .await?;
        let limit = options
            .and_then(|value| value.limit)
            .unwrap_or(5)
            .clamp(1, MAX_QUERY_LIMIT);
        let mut candidates = memory_access
            .store
            .find_duplicate_candidates_with_retrieval(
                scope,
                memory_access.project_key.as_deref(),
                r#type,
                &title,
                content.as_deref().unwrap_or(""),
                &tags,
                &MemoryRetrievalInput { keywords, entities },
                limit,
            )
            .await
            .map_err(store_error("find duplicates"))?;
        let visibility = memory_access.visibility().await?;
        candidates.retain(|item| visibility.allows(item.scope, &item.id));
        Ok(json_result(json!({
            "action": "find_duplicates",
            "candidates": candidates,
        })))
    }

    pub(super) async fn scan_blobs(
        &self,
        ctx: &ToolCtx,
        request: args::ScanBlobs,
    ) -> Result<ToolResult, ToolError> {
        let args::ScanBlobs {
            scope,
            project_key,
            min_sections,
            options,
        } = request;
        let scope = Self::durable_scope(Some(&scope), "scan_blobs supports durable scopes only")?;
        let memory_access = self
            .resolve_memory_access(project_key.as_deref(), ctx, Some(scope))
            .await?;
        let min_sections = min_sections.unwrap_or(3);
        let limit = scan_limit(options);
        let mut report = memory_access
            .store
            .scan_blob_candidates(
                scope,
                memory_access.project_key.as_deref(),
                min_sections,
                limit,
            )
            .await
            .map_err(store_error("scan blobs"))?;
        memory_access.visibility().await?.blobs(&mut report);
        Ok(json_result(json!({
            "action": "scan_blobs",
            "report": report,
        })))
    }

    pub(super) async fn scan_duplicates(
        &self,
        ctx: &ToolCtx,
        request: args::ScanDuplicates,
    ) -> Result<ToolResult, ToolError> {
        let args::ScanDuplicates {
            scope,
            project_key,
            min_score,
            options,
        } = request;
        let scope =
            Self::durable_scope(Some(&scope), "scan_duplicates supports durable scopes only")?;
        let memory_access = self
            .resolve_memory_access(project_key.as_deref(), ctx, Some(scope))
            .await?;
        let min_score = min_score.unwrap_or(0.6);
        let limit = scan_limit(options);
        let mut report = memory_access
            .store
            .scan_duplicate_clusters(
                scope,
                memory_access.project_key.as_deref(),
                min_score,
                5,
                limit,
            )
            .await
            .map_err(store_error("scan duplicates"))?;
        memory_access.visibility().await?.duplicates(&mut report);
        Ok(json_result(json!({
            "action": "scan_duplicates",
            "report": report,
        })))
    }
}
