//! Maintenance actions check source visibility and effective types before mutating.

use super::*;

impl MemoryTool {
    pub(super) async fn split(
        &self,
        ctx: &ToolCtx,
        session_id: &str,
        arg: args::Split,
    ) -> Result<ToolResult, ToolError> {
        ToolError::invalid_if(arg.pieces.is_empty(), "split requires at least one piece")?;
        let access = self
            .resolve_memory_access(arg.project_key.as_deref(), ctx, None)
            .await?;
        access
            .visibility()
            .await?
            .require_ids(std::iter::once(arg.id.as_str()))?;
        let mut split_pieces = Vec::with_capacity(arg.pieces.len());
        let mut retrieval = Vec::with_capacity(arg.pieces.len());
        for piece in arg.pieces {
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
        let id = arg.id.trim();
        let missing = || not_found(id);
        let (scope, source_type) = access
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
        let result = access
            .store
            .split_memory_with_retrieval(
                id,
                access.project_key.as_deref(),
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
        arg: args::Consolidate,
    ) -> Result<ToolResult, ToolError> {
        ToolError::invalid_if(
            arg.ids.len() < 2,
            "consolidate requires at least two source memory ids",
        )?;
        let r#type = arg.r#type.as_deref().map(Self::parse_type).transpose()?;
        let access = self
            .resolve_memory_access(arg.project_key.as_deref(), ctx, None)
            .await?;
        access
            .visibility()
            .await?
            .require_ids(arg.ids.iter().map(String::as_str))?;
        let ids: Vec<String> = arg.ids.iter().map(|id| id.trim().to_string()).collect();
        let missing = || ToolError::execution("one or more source memories not found");
        // Jiandu inherits from the first distinct source. The first
        // requested ID is still first when duplicate IDs are removed.
        let (scope, source_type) = access
            .maintenance_source(&ids[0], "consolidate memories")
            .await?
            .ok_or_else(missing)?;
        let memory_type = r#type.unwrap_or(source_type);
        validate_new_durable_type(scope, memory_type)?;
        let merged = bamboo_memory::memory_store::MemorySplitPiece {
            title: arg.title,
            r#type: Some(memory_type),
            content: arg.content,
            tags: arg.tags,
        };
        let result = access
            .store
            .consolidate_memories_with_retrieval(
                &ids,
                access.project_key.as_deref(),
                &merged,
                &MemoryRetrievalInput {
                    keywords: arg.keywords,
                    entities: arg.entities,
                },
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
        arg: args::Purge,
    ) -> Result<ToolResult, ToolError> {
        let mode = match arg.mode.as_deref().and_then(bamboo_domain::trim_nonempty) {
            Some(value) => Self::parse_status(value)?,
            None => DurableMemoryStatus::Archived,
        };
        let id = arg.id.as_deref().and_then(bamboo_domain::trim_nonempty);
        if let Some(id) = id {
            // An older explicit scope still selects the legacy ID lookup. With no
            // scope at all, let the authorized locator choose the source.
            let requested_scope = arg.scope.as_deref().map(|s| {
                if s.trim().eq_ignore_ascii_case("section") {
                    MemoryScope::Section
                } else {
                    MemoryScope::Global
                }
            });
            let access = self
                .resolve_memory_access(arg.project_key.as_deref(), ctx, requested_scope)
                .await?;
            access
                .visibility()
                .await?
                .require_ids(std::iter::once(id))?;
            let archived = if requested_scope == Some(MemoryScope::Section) {
                access
                    .store
                    .archive_section_memory(id, mode, arg.reason.as_deref())
                    .await
            } else {
                access
                    .store
                    .archive_memory(
                        id,
                        access.project_key.as_deref(),
                        mode,
                        arg.reason.as_deref(),
                    )
                    .await
            };
            let doc = archived
                .map_err(store_error("purge memory"))?
                .ok_or_else(|| not_found(id))?;
            Ok(ToolResult::json(json!({
                "action": "purge",
                "id": doc.frontmatter.id,
                "status": doc.frontmatter.status,
            })))
        } else {
            let (scope, access) = self
                .durable_access(
                    ctx,
                    arg.scope.as_deref(),
                    arg.project_key.as_deref(),
                    "purge supports durable scopes only in v1",
                )
                .await?;
            access.visibility().await?.require_bulk(scope)?;
            let (filter_types, filter_statuses, filter_granularity) =
                Self::parse_query_filters(arg.filters.as_ref())?;
            let result = access
                .store
                .purge_memories(
                    scope,
                    access.project_key.as_deref(),
                    filter_types.as_ref(),
                    filter_statuses.as_ref(),
                    filter_granularity.as_ref(),
                    mode,
                    arg.reason.as_deref(),
                )
                .await
                .map_err(store_error("purge memory"))?;
            Ok(data_result("purge", result))
        }
    }
}
