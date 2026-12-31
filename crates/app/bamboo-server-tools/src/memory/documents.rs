//! Durable document reads and writes.

use super::*;
use bamboo_domain::JsonFields;

impl MemoryTool {
    pub(super) async fn query(
        &self,
        ctx: &ToolCtx,
        arg: args::Query,
    ) -> Result<ToolResult, ToolError> {
        let (scope, access) = self.durable_access(ctx,Some(&arg.scope),arg.project_key.as_deref(),"query supports durable scopes only; use session_read/session_list_topics for session scope").await?;
        let query = Self::query_with_aliases(arg.query, arg.aliases)?;
        let options = arg.options.unwrap_or_default();
        let options = MemoryQueryOptions {
            limit: options.limit.map(|n| n.min(MAX_QUERY_LIMIT)),
            max_chars: options.max_chars.map(|n| n.min(MAX_MAX_CHARS)),
            cursor: options.cursor,
            include_related: options.include_related.unwrap_or(false),
        };
        let (filter_types, filter_statuses, filter_granularity) =
            Self::parse_query_filters(arg.filters.as_ref())?;
        let mut result = access
            .store
            .query_scope(
                scope,
                access.project_key.as_deref(),
                query.as_deref(),
                filter_types.as_ref(),
                filter_statuses.as_ref(),
                filter_granularity.as_ref(),
                &options,
            )
            .await
            .map_err(store_error("query memory"))?;
        access.visibility().await?.query(&mut result);
        Ok(ToolResult::json(json!({
            "action": "query",
            "success": true,
            "data": result,
            "summary": bamboo_memory::memory_store::summary_json(result.returned_count, result.matched_count),
            "warnings": [],
        })))
    }

    pub(super) async fn get(&self, ctx: &ToolCtx, arg: args::Get) -> Result<ToolResult, ToolError> {
        let access = self
            .resolve_memory_access(arg.project_key.as_deref(), ctx, None)
            .await?;
        let max_chars = arg
            .options
            .and_then(|value| value.max_chars)
            .unwrap_or(MAX_MAX_CHARS)
            .min(MAX_MAX_CHARS);
        let id = arg.id.trim();
        let mut doc = access
            .store
            .get_memory(id, access.project_key.as_deref())
            .await
            .map_err(store_error("get memory"))?
            .ok_or_else(|| not_found(id))?;
        access.visibility().await?.document(&mut doc)?;
        let (body, truncated) = bamboo_memory::memory_store::truncate_chars(&doc.body, max_chars);
        doc.body = body;
        let retrieval_metadata_truncated = bound_retrieval_metadata(&mut doc);
        // Return evidence counts, never the growing session and event receipt lists.
        let mut frontmatter = json!(doc.frontmatter);
        if let Some(evidence) = frontmatter.object_field_mut("learning") {
            evidence.remove("observations");
            evidence.remove("outcomes");
        }
        Ok(ToolResult::json(json!({
            "action": "get",
            "id": doc.frontmatter.id,
            "memory": {
                "frontmatter": frontmatter,
                "body": doc.body,
                "path": doc.path,
                "body_truncated": truncated,
                "retrieval_metadata_truncated": retrieval_metadata_truncated,
            }
        })))
    }

    pub(super) async fn write(
        &self,
        ctx: &ToolCtx,
        session_id: &str,
        arg: args::Write,
    ) -> Result<ToolResult, ToolError> {
        let scope = Self::durable_scope(
            Some(&arg.scope),
            "write supports durable scopes only; use session_replace/session_append for session scope",
        )?;
        let granularity = Self::parse_granularity(arg.granularity.as_deref())?;
        let access = self
            .resolve_memory_access(arg.project_key.as_deref(), ctx, Some(scope))
            .await?;
        let memory_type = Self::parse_type(&arg.r#type)?;
        validate_new_durable_type(scope, memory_type)?;
        let doc = access
            .store
            .write_memory_with_retrieval(
                scope,
                access.project_key.as_deref(),
                memory_type,
                &arg.title,
                &arg.content,
                &arg.tags,
                &MemoryRetrievalInput {
                    keywords: arg.keywords,
                    entities: arg.entities,
                },
                Some(session_id),
                "main-model",
                arg.options
                    .and_then(|value| value.allow_merge_if_similar)
                    .unwrap_or(false),
                granularity,
            )
            .await
            .map_err(store_error("write memory"))?;
        access.visibility().await?.require(
            scope,
            &doc.frontmatter.id,
            Some(doc.frontmatter.status),
        )?;
        let mut result = json!({
            "action": "write",
            "memory": {
                "id": doc.frontmatter.id,
                "title": doc.frontmatter.title,
                "type": doc.frontmatter.r#type,
                "scope": doc.frontmatter.scope,
                "status": doc.frontmatter.status,
                "project_key": doc.frontmatter.project_key,
                "path": doc.path,
            }
        });
        if let Some(section_id) = doc.frontmatter.section_id {
            result["memory"]["section_id"] = json!(section_id);
        }
        Ok(ToolResult::json(result))
    }

    pub(super) async fn merge(
        &self,
        ctx: &ToolCtx,
        session_id: &str,
        arg: args::Merge,
    ) -> Result<ToolResult, ToolError> {
        let access = self
            .resolve_memory_access(arg.project_key.as_deref(), ctx, None)
            .await?;
        access.visibility().await?.require_ids(
            std::iter::once(arg.id.as_str())
                .chain(arg.source_memory_ids.iter().map(String::as_str)),
        )?;
        let id = arg.id.trim();
        let mode = Self::parse_merge_mode(arg.mode.as_deref())?;
        if matches!(mode.as_deref(), Some("contradict")) {
            let result = access
                .store
                .mark_memory_contradicted(
                    id,
                    access.project_key.as_deref(),
                    &arg.source_memory_ids,
                    arg.reason.as_deref().or(Some(arg.content.trim())),
                    Some(session_id),
                    "main-model",
                )
                .await
                .map_err(store_error("contradict memory"))?
                .ok_or_else(|| not_found(id))?;
            Ok(ToolResult::json(json!({
                "action": "merge",
                "mode": "contradict",
                "data": result,
            })))
        } else {
            let result = access
                .store
                .merge_memory_with_retrieval(
                    id,
                    access.project_key.as_deref(),
                    &arg.content,
                    &arg.tags,
                    &MemoryRetrievalInput {
                        keywords: arg.keywords,
                        entities: arg.entities,
                    },
                    Some(session_id),
                    "main-model",
                    &arg.source_memory_ids,
                )
                .await
                .map_err(store_error("merge memory"))?
                .ok_or_else(|| not_found(id))?;
            Ok(ToolResult::json(json!({
                "action": "merge",
                "mode": mode.unwrap_or_else(|| "merge".to_string()),
                "data": result,
            })))
        }
    }
}
