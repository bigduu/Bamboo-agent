//! Durable document reads and writes.

use super::*;

impl MemoryTool {
    pub(super) async fn query(
        &self,
        ctx: &ToolCtx,
        request: args::Query,
    ) -> Result<ToolResult, ToolError> {
        let args::Query {
            scope,
            query,
            aliases,
            filters,
            project_key,
            options,
        } = request;
        let scope = Self::durable_scope(
            Some(&scope),
            "query supports durable scopes only; use session_read/session_list_topics for session scope",
        )?;
        let memory_access = self
            .resolve_memory_access(project_key.as_deref(), ctx, Some(scope))
            .await?;
        let query = Self::query_with_aliases(query, aliases)?;
        let options = options.unwrap_or_default();
        let options = MemoryQueryOptions {
            limit: options.limit.map(|n| n.min(MAX_QUERY_LIMIT)),
            max_chars: options.max_chars.map(|n| n.min(MAX_MAX_CHARS)),
            cursor: options.cursor,
            include_related: options.include_related.unwrap_or(false),
        };
        let (filter_types, filter_statuses, filter_granularity) =
            Self::parse_query_filters(filters.as_ref())?;
        let mut result = memory_access
            .store
            .query_scope(
                scope,
                memory_access.project_key.as_deref(),
                query.as_deref(),
                filter_types.as_ref(),
                filter_statuses.as_ref(),
                filter_granularity.as_ref(),
                &options,
            )
            .await
            .map_err(store_error("query memory"))?;
        memory_access.visibility().await?.query(&mut result);
        Ok(json_result(json!({
            "action": "query",
            "success": true,
            "data": result,
            "summary": bamboo_memory::memory_store::summary_json(result.returned_count, result.matched_count),
            "warnings": [],
        })))
    }

    pub(super) async fn get(
        &self,
        ctx: &ToolCtx,
        request: args::Get,
    ) -> Result<ToolResult, ToolError> {
        let args::Get {
            id,
            project_key,
            options,
        } = request;
        let memory_access = self
            .resolve_memory_access(project_key.as_deref(), ctx, None)
            .await?;
        let max_chars = options
            .and_then(|value| value.max_chars)
            .unwrap_or(MAX_MAX_CHARS)
            .min(MAX_MAX_CHARS);
        let id = id.trim();
        let mut doc = memory_access
            .store
            .get_memory(id, memory_access.project_key.as_deref())
            .await
            .map_err(store_error("get memory"))?
            .ok_or_else(|| not_found(id))?;
        memory_access.visibility().await?.document(&mut doc)?;
        let (body, truncated) = bamboo_memory::memory_store::truncate_chars(&doc.body, max_chars);
        doc.body = body;
        let retrieval_metadata_truncated = bound_retrieval_metadata(&mut doc);
        // Return evidence counts, never the growing session and event receipt lists.
        let mut frontmatter = json!(doc.frontmatter);
        if let Some(evidence) = frontmatter
            .get_mut("learning")
            .and_then(|value| value.as_object_mut())
        {
            evidence.remove("observations");
            evidence.remove("outcomes");
        }
        Ok(json_result(json!({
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
        request: args::Write,
    ) -> Result<ToolResult, ToolError> {
        let args::Write {
            scope,
            r#type,
            title,
            content,
            tags,
            keywords,
            entities,
            project_key,
            granularity,
            options,
        } = request;
        let scope = Self::durable_scope(
            Some(&scope),
            "write supports durable scopes only; use session_replace/session_append for session scope",
        )?;
        let granularity = Self::parse_granularity(granularity.as_deref())?;
        let memory_access = self
            .resolve_memory_access(project_key.as_deref(), ctx, Some(scope))
            .await?;
        let memory_type = Self::parse_type(&r#type)?;
        validate_new_durable_type(scope, memory_type)?;
        let doc = memory_access
            .store
            .write_memory_with_retrieval(
                scope,
                memory_access.project_key.as_deref(),
                memory_type,
                &title,
                &content,
                &tags,
                &MemoryRetrievalInput { keywords, entities },
                Some(session_id),
                "main-model",
                options
                    .and_then(|value| value.allow_merge_if_similar)
                    .unwrap_or(false),
                granularity,
            )
            .await
            .map_err(store_error("write memory"))?;
        memory_access.visibility().await?.require(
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
        Ok(json_result(result))
    }

    pub(super) async fn merge(
        &self,
        ctx: &ToolCtx,
        session_id: &str,
        request: args::Merge,
    ) -> Result<ToolResult, ToolError> {
        let args::Merge {
            id,
            content,
            tags,
            keywords,
            entities,
            project_key,
            source_memory_ids,
            mode,
            reason,
        } = request;
        let memory_access = self
            .resolve_memory_access(project_key.as_deref(), ctx, None)
            .await?;
        memory_access.visibility().await?.require_ids(
            std::iter::once(id.as_str()).chain(source_memory_ids.iter().map(String::as_str)),
        )?;
        let id = id.trim();
        let mode = Self::parse_merge_mode(mode.as_deref())?;
        if matches!(mode.as_deref(), Some("contradict")) {
            let result = memory_access
                .store
                .mark_memory_contradicted(
                    id,
                    memory_access.project_key.as_deref(),
                    &source_memory_ids,
                    reason.as_deref().or(Some(content.trim())),
                    Some(session_id),
                    "main-model",
                )
                .await
                .map_err(store_error("contradict memory"))?
                .ok_or_else(|| not_found(id))?;
            Ok(json_result(json!({
                "action": "merge",
                "mode": "contradict",
                "data": result,
            })))
        } else {
            let result = memory_access
                .store
                .merge_memory_with_retrieval(
                    id,
                    memory_access.project_key.as_deref(),
                    &content,
                    &tags,
                    &MemoryRetrievalInput { keywords, entities },
                    Some(session_id),
                    "main-model",
                    &source_memory_ids,
                )
                .await
                .map_err(store_error("merge memory"))?
                .ok_or_else(|| not_found(id))?;
            Ok(json_result(json!({
                "action": "merge",
                "mode": mode.unwrap_or_else(|| "merge".to_string()),
                "data": result,
            })))
        }
    }
}
