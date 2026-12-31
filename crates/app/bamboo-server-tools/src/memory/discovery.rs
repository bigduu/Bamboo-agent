//! Similarity search and bounded maintenance scans.

use super::*;

fn scan_limit(options: Option<args::MemoryActionOptions>) -> usize {
    options.and_then(|o| o.limit).unwrap_or(20).clamp(1, 200)
}

impl MemoryTool {
    pub(super) async fn find_duplicates(
        &self,
        ctx: &ToolCtx,
        arg: args::FindDuplicates,
    ) -> Result<ToolResult, ToolError> {
        let scope = Self::durable_scope(
            Some(&arg.scope),
            "find_duplicates supports durable scopes only",
        )?;
        let r#type = arg.r#type.as_deref().map(Self::parse_type).transpose()?;
        let access = self
            .resolve_memory_access(arg.project_key.as_deref(), ctx, Some(scope))
            .await?;
        let limit = arg
            .options
            .and_then(|value| value.limit)
            .unwrap_or(5)
            .clamp(1, MAX_QUERY_LIMIT);
        let mut candidates = access
            .store
            .find_duplicate_candidates_with_retrieval(
                scope,
                access.project_key.as_deref(),
                r#type,
                &arg.title,
                arg.content.as_deref().unwrap_or(""),
                &arg.tags,
                &MemoryRetrievalInput {
                    keywords: arg.keywords,
                    entities: arg.entities,
                },
                limit,
            )
            .await
            .map_err(store_error("find duplicates"))?;
        let visibility = access.visibility().await?;
        candidates.retain(|item| visibility.allows(item.scope, &item.id));
        Ok(ToolResult::json(json!({
            "action": "find_duplicates",
            "candidates": candidates,
        })))
    }

    pub(super) async fn scan_blobs(
        &self,
        ctx: &ToolCtx,
        arg: args::ScanBlobs,
    ) -> Result<ToolResult, ToolError> {
        let (scope, access) = self
            .durable_access(
                ctx,
                Some(&arg.scope),
                arg.project_key.as_deref(),
                "scan_blobs supports durable scopes only",
            )
            .await?;
        let limit = scan_limit(arg.options);
        let mut report = access
            .store
            .scan_blob_candidates(
                scope,
                access.project_key.as_deref(),
                arg.min_sections.unwrap_or(3),
                limit,
            )
            .await
            .map_err(store_error("scan blobs"))?;
        access.visibility().await?.blobs(&mut report);
        Ok(ToolResult::json(json!({
            "action": "scan_blobs",
            "report": report,
        })))
    }

    pub(super) async fn scan_duplicates(
        &self,
        ctx: &ToolCtx,
        arg: args::ScanDuplicates,
    ) -> Result<ToolResult, ToolError> {
        let (scope, access) = self
            .durable_access(
                ctx,
                Some(&arg.scope),
                arg.project_key.as_deref(),
                "scan_duplicates supports durable scopes only",
            )
            .await?;
        let limit = scan_limit(arg.options);
        let mut report = access
            .store
            .scan_duplicate_clusters(
                scope,
                access.project_key.as_deref(),
                arg.min_score.unwrap_or(0.6),
                5,
                limit,
            )
            .await
            .map_err(store_error("scan duplicates"))?;
        access.visibility().await?.duplicates(&mut report);
        Ok(ToolResult::json(json!({
            "action": "scan_duplicates",
            "report": report,
        })))
    }
}
