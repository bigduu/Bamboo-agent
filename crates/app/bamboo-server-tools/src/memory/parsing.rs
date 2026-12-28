//! Argument parsing / validation helpers for [`MemoryTool`].

use std::collections::HashSet;

use bamboo_agent_core::tools::ToolError;
use bamboo_memory::memory_store::{
    DurableMemoryStatus, DurableMemoryType, MemoryScope, TemporalGranularity,
};

use super::args::{FilterTypeSet, MemoryArgs, QueryFilters};
use super::{MemoryTool, MAX_MEMORY_QUERY_CHARS, MAX_QUERY_ALIASES};

impl MemoryTool {
    pub(super) fn parse_arguments(
        args: serde_json::Value,
        plan_read_only: bool,
    ) -> Result<MemoryArgs, ToolError> {
        if args.get("section_id").is_some() {
            return Err(ToolError::InvalidArguments(
                "section_id comes from Bamboo's server-side assignment. Select the scope with scope=section."
                    .to_string(),
            ));
        }
        if plan_read_only
            && !args
                .get("action")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|action| {
                    matches!(
                        action,
                        "session_read"
                            | "session_append"
                            | "session_replace"
                            | "session_clear"
                            | "session_list_topics"
                    )
                })
        {
            return Err(ToolError::Execution(
                "Plan Mode permits only Session note operations through memory".into(),
            ));
        }
        if let Some(action @ ("reflect" | "lessons")) = args["action"].as_str() {
            let fields: &[&str] = if action == "reflect" {
                &["action", "scope", "kind", "title", "content", "triggers"]
            } else {
                &["action", "scope", "query"]
            };
            if args
                .as_object()
                .is_some_and(|obj| obj.keys().any(|key| !fields.contains(&key.as_str())))
            {
                return Err(ToolError::InvalidArguments("Unexpected learning argument; only the host may provide evidence or identities".into()));
            }
        }
        serde_json::from_value(args)
            .map_err(|error| ToolError::InvalidArguments(format!("Invalid memory args: {error}")))
    }

    pub(super) fn durable_scope(
        scope: Option<&str>,
        session_error: &'static str,
    ) -> Result<MemoryScope, ToolError> {
        match Self::parse_scope(scope)? {
            MemoryScope::Session => Err(ToolError::InvalidArguments(session_error.into())),
            scope => Ok(scope),
        }
    }

    // Keep the native query contract in sync with Jiandu MCP.
    pub(super) fn query_with_aliases(
        query: Option<String>,
        aliases: Vec<String>,
    ) -> Result<Option<String>, ToolError> {
        if aliases.is_empty() {
            return Ok(query);
        }
        let mut query = query
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| {
                ToolError::InvalidArguments("aliases require a nonblank query".into())
            })?;
        if aliases.len() > MAX_QUERY_ALIASES {
            return Err(ToolError::InvalidArguments(format!(
                "at most {MAX_QUERY_ALIASES} aliases are allowed"
            )));
        }
        let mut length = query.chars().count();
        for alias in aliases {
            let alias = alias.trim();
            if alias.is_empty() {
                return Err(ToolError::InvalidArguments(
                    "aliases must be nonblank".into(),
                ));
            }
            length += 1 + alias.chars().count();
            if length > MAX_MEMORY_QUERY_CHARS {
                return Err(ToolError::InvalidArguments(format!(
                    "query with aliases exceeds {MAX_MEMORY_QUERY_CHARS} characters"
                )));
            }
            query.push(' ');
            query.push_str(alias);
        }
        Ok(Some(query))
    }

    pub(super) fn parse_scope(scope: Option<&str>) -> Result<MemoryScope, ToolError> {
        match scope
            .unwrap_or("session")
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "session" => Ok(MemoryScope::Session),
            "section" => Ok(MemoryScope::Section),
            "project" => Ok(MemoryScope::Project),
            "global" => Ok(MemoryScope::Global),
            other => Err(ToolError::InvalidArguments(format!(
                "invalid scope '{other}'; expected one of: session, section, project, global"
            ))),
        }
    }

    /// Parse an optional temporal granularity. `None`/empty stays `None` (the memory
    /// simply carries no temporal dimension), preserving back-compat. An unknown
    /// non-empty value is rejected so typos surface instead of silently dropping.
    pub(super) fn parse_granularity(
        granularity: Option<&str>,
    ) -> Result<Option<TemporalGranularity>, ToolError> {
        let Some(value) = granularity.map(str::trim).filter(|value| !value.is_empty()) else {
            return Ok(None);
        };
        TemporalGranularity::parse(value).map(Some).ok_or_else(|| {
            ToolError::InvalidArguments(format!(
                "invalid granularity '{value}'; expected one of: day, week, month, quarter, year"
            ))
        })
    }

    pub(super) fn parse_type(value: &str) -> Result<DurableMemoryType, ToolError> {
        match value.trim().to_ascii_lowercase().as_str() {
            "user" => Ok(DurableMemoryType::User),
            "feedback" => Ok(DurableMemoryType::Feedback),
            "project" => Ok(DurableMemoryType::Project),
            "reference" => Ok(DurableMemoryType::Reference),
            other => Err(ToolError::InvalidArguments(format!(
                "invalid type '{other}'; expected one of: user, feedback, project, reference"
            ))),
        }
    }

    pub(super) fn parse_status(value: &str) -> Result<DurableMemoryStatus, ToolError> {
        match value.trim().to_ascii_lowercase().as_str() {
            "active" => Ok(DurableMemoryStatus::Active),
            "stale" => Ok(DurableMemoryStatus::Stale),
            "superseded" => Ok(DurableMemoryStatus::Superseded),
            "contradicted" => Ok(DurableMemoryStatus::Contradicted),
            "archived" => Ok(DurableMemoryStatus::Archived),
            other => Err(ToolError::InvalidArguments(format!(
                "invalid status '{other}'; expected one of: active, stale, superseded, contradicted, archived"
            ))),
        }
    }

    pub(super) fn parse_query_filters(
        filters: Option<&QueryFilters>,
    ) -> Result<FilterTypeSet, ToolError> {
        // Each sub-filter is gated on ITS OWN list being non-empty, not merely on
        // `filters` being present. Without the `filter(...)` guard, a caller that
        // sets e.g. `{"filters":{"granularity":["week"]}}` (leaving `type`/
        // `status` at their empty-vec defaults) would turn the omitted fields into
        // `Some(<empty set>)`, which matches NOTHING — silently filtering out
        // every memory instead of leaving those two dimensions unfiltered.
        let filter_types = filters
            .filter(|value| !value.r#type.is_empty())
            .map(|value| {
                value
                    .r#type
                    .iter()
                    .map(|item| Self::parse_type(item))
                    .collect::<Result<HashSet<_>, _>>()
            })
            .transpose()?;
        let filter_statuses = filters
            .filter(|value| !value.status.is_empty())
            .map(|value| {
                value
                    .status
                    .iter()
                    .map(|item| Self::parse_status(item))
                    .collect::<Result<HashSet<_>, _>>()
            })
            .transpose()?;
        // Empty/omitted granularity list stays `None` (no filtering, back-compat)
        // rather than an empty set (which would match nothing) — same convention
        // as `filter_types`/`filter_statuses` above. Each entry must be a concrete
        // granularity token (typos surface as errors, same as the other filters).
        let filter_granularity = filters
            .filter(|value| !value.granularity.is_empty())
            .map(|value| {
                value
                    .granularity
                    .iter()
                    .map(|item| {
                        TemporalGranularity::parse(item).ok_or_else(|| {
                            ToolError::InvalidArguments(format!(
                                "invalid granularity filter '{item}'; expected one of: day, week, month, quarter, year"
                            ))
                        })
                    })
                    .collect::<Result<HashSet<_>, _>>()
            })
            .transpose()?;
        Ok((filter_types, filter_statuses, filter_granularity))
    }

    pub(super) fn parse_merge_mode(value: Option<&str>) -> Result<Option<String>, ToolError> {
        let Some(mode) = value.map(str::trim).filter(|value| !value.is_empty()) else {
            return Ok(None);
        };
        let normalized = mode.to_ascii_lowercase();
        match normalized.as_str() {
            "semantic_merge" | "merge" | "contradict" => Ok(Some(normalized)),
            other => Err(ToolError::InvalidArguments(format!(
                "invalid merge mode '{other}'; expected one of: merge, semantic_merge, contradict"
            ))),
        }
    }
}
