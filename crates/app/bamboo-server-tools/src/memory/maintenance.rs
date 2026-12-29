//! Maintenance actions check source visibility and effective types before mutating.

use super::*;

impl MemoryTool {
    pub(super) async fn split(
        &self,
        ctx: &ToolCtx,
        session_id: &str,
        request: args::Split,
    ) -> Result<ToolResult, ToolError> {
        let args::Split {
            id,
            project_key,
            pieces,
        } = request;
        if pieces.is_empty() {
            return Err(ToolError::InvalidArguments(
                "split requires at least one piece".to_string(),
            ));
        }
        let memory_access = self
            .resolve_memory_access(project_key.as_deref(), ctx, None)
            .await?;
        memory_access
            .visibility()
            .await?
            .require_ids(std::iter::once(id.as_str()))?;
        let mut split_pieces = Vec::with_capacity(pieces.len());
        let mut retrieval = Vec::with_capacity(pieces.len());
        for piece in pieces {
            let r#type = piece.r#type.as_deref().map(Self::parse_type).transpose()?;
            split_pieces.push(bamboo_memory::memory_store::MemorySplitPiece {
                title: piece.title,
                r#type,
                content: piece.content,
                tags: piece.tags,
            });
            retrieval.push(MemoryRetrievalInput {
                keywords: piece.keywords,
                entities: piece.entities,
            });
        }
        let id = id.trim();
        let missing = || not_found(id);
        let (scope, source_type) = memory_access
            .maintenance_source(id, "split memory")
            .await?
            .ok_or_else(missing)?;
        // Jiandu resolves omitted types from the source. Validate the
        // whole batch and pass the approved effective types explicitly.
        for piece in &mut split_pieces {
            let memory_type = piece.r#type.unwrap_or(source_type);
            validate_new_durable_type(scope, memory_type)?;
            piece.r#type = Some(memory_type);
        }
        let result = memory_access
            .store
            .split_memory_with_retrieval(
                id,
                memory_access.project_key.as_deref(),
                &split_pieces,
                &retrieval,
                Some(session_id),
                "main-model",
            )
            .await
            .map_err(store_error("split memory"))?
            .ok_or_else(missing)?;
        Ok(data_result("split", result))
    }

    pub(super) async fn consolidate(
        &self,
        ctx: &ToolCtx,
        session_id: &str,
        request: args::Consolidate,
    ) -> Result<ToolResult, ToolError> {
        let args::Consolidate {
            ids,
            title,
            content,
            r#type,
            tags,
            keywords,
            entities,
            project_key,
        } = request;
        if ids.len() < 2 {
            return Err(ToolError::InvalidArguments(
                "consolidate requires at least two source memory ids".to_string(),
            ));
        }
        let r#type = r#type.as_deref().map(Self::parse_type).transpose()?;
        let memory_access = self
            .resolve_memory_access(project_key.as_deref(), ctx, None)
            .await?;
        memory_access
            .visibility()
            .await?
            .require_ids(ids.iter().map(String::as_str))?;
        let ids: Vec<String> = ids.iter().map(|id| id.trim().to_string()).collect();
        let missing = || ToolError::Execution("one or more source memories not found".to_string());
        // Jiandu inherits from the first distinct source. The first
        // requested ID is still first when duplicate IDs are removed.
        let (scope, source_type) = memory_access
            .maintenance_source(&ids[0], "consolidate memories")
            .await?
            .ok_or_else(missing)?;
        let memory_type = r#type.unwrap_or(source_type);
        validate_new_durable_type(scope, memory_type)?;
        let merged = bamboo_memory::memory_store::MemorySplitPiece {
            title,
            r#type: Some(memory_type),
            content,
            tags,
        };
        let result = memory_access
            .store
            .consolidate_memories_with_retrieval(
                &ids,
                memory_access.project_key.as_deref(),
                &merged,
                &MemoryRetrievalInput { keywords, entities },
                Some(session_id),
                "main-model",
            )
            .await
            .map_err(store_error("consolidate memories"))?
            .ok_or_else(missing)?;
        Ok(data_result("consolidate", result))
    }

    pub(super) async fn purge(
        &self,
        ctx: &ToolCtx,
        request: args::Purge,
    ) -> Result<ToolResult, ToolError> {
        let args::Purge {
            id,
            scope,
            reason,
            project_key,
            filters,
            mode,
        } = request;
        let mode = match mode
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            Some(value) => Self::parse_status(value)?,
            None => DurableMemoryStatus::Archived,
        };
        let id = id
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty());
        if let Some(id) = id {
            // An older explicit scope still selects the legacy ID lookup. With no
            // scope at all, let the authorized locator choose the source.
            let requested_scope = scope.as_deref().map(|s| {
                if s.trim().eq_ignore_ascii_case("section") {
                    MemoryScope::Section
                } else {
                    MemoryScope::Global
                }
            });
            let memory_access = self
                .resolve_memory_access(project_key.as_deref(), ctx, requested_scope)
                .await?;
            memory_access
                .visibility()
                .await?
                .require_ids(std::iter::once(id))?;
            let archived = if requested_scope == Some(MemoryScope::Section) {
                memory_access
                    .store
                    .archive_section_memory(id, mode, reason.as_deref())
                    .await
            } else {
                memory_access
                    .store
                    .archive_memory(
                        id,
                        memory_access.project_key.as_deref(),
                        mode,
                        reason.as_deref(),
                    )
                    .await
            };
            let doc = archived
                .map_err(store_error("purge memory"))?
                .ok_or_else(|| not_found(id))?;
            Ok(json_result(json!({
                "action": "purge",
                "id": doc.frontmatter.id,
                "status": doc.frontmatter.status,
            })))
        } else {
            let scope =
                Self::durable_scope(scope.as_deref(), "purge supports durable scopes only in v1")?;
            let memory_access = self
                .resolve_memory_access(project_key.as_deref(), ctx, Some(scope))
                .await?;
            memory_access.visibility().await?.require_bulk(scope)?;
            let (filter_types, filter_statuses, filter_granularity) =
                Self::parse_query_filters(filters.as_ref())?;
            let result = memory_access
                .store
                .purge_memories(
                    scope,
                    memory_access.project_key.as_deref(),
                    filter_types.as_ref(),
                    filter_statuses.as_ref(),
                    filter_granularity.as_ref(),
                    mode,
                    reason.as_deref(),
                )
                .await
                .map_err(store_error("purge memory"))?;
            Ok(data_result("purge", result))
        }
    }
}
