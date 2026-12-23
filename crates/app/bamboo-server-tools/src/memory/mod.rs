use std::sync::Arc;

use async_trait::async_trait;
use serde_json::json;

use bamboo_agent_core::tools::{Tool, ToolClass, ToolCtx, ToolError, ToolOutcome, ToolResult};
use bamboo_agent_core::Session;
use bamboo_engine::project_context::{ProjectContextResolver, SessionProjectIdentity};
use bamboo_memory::memory_store::{
    normalize_retrieval_terms, normalize_tags, DurableMemoryDocument, DurableMemoryStatus,
    DurableMemoryType, MemoryQueryOptions, MemoryRetrievalInput, MemoryScope, MemoryStore,
    DEFAULT_QUERY_LIMIT, MAX_EXPLICIT_MEMORY_ENTITIES, MAX_EXPLICIT_MEMORY_KEYWORDS, MAX_MAX_CHARS,
    MAX_MEMORY_ENTITIES, MAX_MEMORY_ID_LEN, MAX_MEMORY_KEYWORDS, MAX_MEMORY_QUERY_CHARS,
    MAX_MEMORY_TAGS, MAX_MEMORY_TAG_CHARS, MAX_MEMORY_TITLE_LEN, MAX_QUERY_LIMIT,
    MAX_RETRIEVAL_TERM_CHARS,
};
use bamboo_projects::ProjectStore;
use bamboo_tools::tools::session_memory::{
    execute_session_memory_action, SessionMemoryAction, MEMORY_SESSION_ACTION_NAMES,
};

mod args;
mod parsing;
mod section;
mod visibility;

#[cfg(test)]
mod tests;

use args::MemoryArgs;

const MAX_QUERY_ALIASES: usize = 8;
const SECTION_UNAVAILABLE: &str = "Section memory requires a current server-assigned Section. Use Project or Global for facts of those scopes. Keep Section-only context in Session notes.";

#[derive(Clone)]
pub struct MemoryTool {
    session_repo: bamboo_engine::SessionRepository,
    memory_store: MemoryStore,
    project_store: Option<Arc<ProjectStore>>,
}

struct ResolvedMemoryAccess {
    session: Option<Box<Session>>,
    store: MemoryStore,
    project_key: Option<String>,
}

impl ResolvedMemoryAccess {
    async fn maintenance_source(
        &self,
        id: &str,
        error_context: &str,
    ) -> Result<Option<(MemoryScope, DurableMemoryType)>, ToolError> {
        // Resolve through the same authorized locator order as the mutation.
        // An assigned Project alone does not make a Global source Project-scoped.
        self.store
            .get_memory(id, self.project_key.as_deref())
            .await
            .map(|source| source.map(|doc| (doc.frontmatter.scope, doc.frontmatter.r#type)))
            .map_err(|error| ToolError::Execution(format!("{error_context}: {error}")))
    }
}

fn learning_result(action: &str, data: impl serde::Serialize) -> ToolResult {
    ToolResult {
        success: true,
        result: json!({"action":action,"data":data}).to_string(),
        display_preference: Some("json".into()),
        images: Vec::new(),
    }
}

fn validate_new_durable_type(
    scope: MemoryScope,
    memory_type: DurableMemoryType,
) -> Result<(), ToolError> {
    if scope == MemoryScope::Global && memory_type == DurableMemoryType::Project {
        return Err(ToolError::InvalidArguments(
            "Project-typed memory requires Project or an assigned Section scope".to_string(),
        ));
    }
    Ok(())
}

fn bound_retrieval_metadata(doc: &mut DurableMemoryDocument) -> bool {
    let original_tags = doc.frontmatter.tags.clone();
    let original_keywords = doc.frontmatter.retrieval.keywords.clone();
    let original_entities = doc.frontmatter.retrieval.entities.clone();

    doc.frontmatter.tags = normalize_tags(original_tags.iter().map(String::as_str));
    doc.frontmatter.retrieval.keywords = normalize_retrieval_terms(
        original_keywords.iter().map(String::as_str),
        MAX_MEMORY_KEYWORDS,
    );
    doc.frontmatter.retrieval.entities = normalize_retrieval_terms(
        original_entities.iter().map(String::as_str),
        MAX_MEMORY_ENTITIES,
    );

    original_tags != doc.frontmatter.tags
        || original_keywords != doc.frontmatter.retrieval.keywords
        || original_entities != doc.frontmatter.retrieval.entities
}

impl MemoryTool {
    pub fn with_defaults(session_repo: bamboo_engine::SessionRepository) -> Self {
        Self::with_store(session_repo, MemoryStore::with_defaults())
    }

    pub fn new(
        session_repo: bamboo_engine::SessionRepository,
        data_dir: impl Into<std::path::PathBuf>,
    ) -> Self {
        Self::with_store(session_repo, MemoryStore::new(data_dir))
    }

    pub fn with_store(
        session_repo: bamboo_engine::SessionRepository,
        memory_store: MemoryStore,
    ) -> Self {
        Self {
            session_repo,
            memory_store,
            project_store: None,
        }
    }

    pub fn with_project_store(mut self, project_store: Arc<ProjectStore>) -> Self {
        self.project_store = Some(project_store);
        self
    }

    async fn session_for_context(&self, ctx: &ToolCtx) -> Result<Option<Box<Session>>, ToolError> {
        let unavailable = || ToolError::Execution("Memory caller is no longer current".into());
        let id = ctx.session_id().ok_or_else(unavailable)?;
        if let Some(caller) = ctx.executing_caller.as_deref() {
            // Never let a stale cache entry or a reused session id select a
            // different input, Project or Section for this operation.
            let session = self
                .session_repo
                .storage()
                .load_session(id)
                .await
                .map_err(|_| unavailable())?
                .ok_or_else(unavailable)?;
            if session.id != id || !caller.matches_session(&session) {
                return Err(unavailable());
            }
            return Ok(Some(Box::new(session)));
        }
        Ok(self.session_repo.load(id).await.map(Box::new))
    }

    async fn resolve_memory_access(
        &self,
        explicit: Option<&str>,
        ctx: &ToolCtx,
        requested_scope: Option<MemoryScope>,
    ) -> Result<ResolvedMemoryAccess, ToolError> {
        let explicit = explicit
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToString::to_string);
        let session = self.session_for_context(ctx).await?;
        let project = match session
            .as_deref()
            .map(ProjectContextResolver::session_project_identity)
        {
            Some(SessionProjectIdentity::Assigned(project_id)) => Some(project_id),
            Some(SessionProjectIdentity::Invalid { raw, message }) => {
                return Err(ToolError::InvalidArguments(format!(
                    "session carries an invalid Project identity '{raw}': {message}"
                )));
            }
            _ => None,
        };
        if let Some(project_id) = project {
            if explicit
                .as_deref()
                .is_some_and(|requested| requested != project_id.as_str())
            {
                return Err(ToolError::InvalidArguments(
                    "project_key cannot override the session's assigned Project".to_string(),
                ));
            }
            let section_id = if matches!(requested_scope, Some(MemoryScope::Section) | None) {
                self.section_for_context(ctx, &project_id).await
            } else {
                None
            };
            if requested_scope == Some(MemoryScope::Section) && section_id.is_none() {
                return Err(ToolError::InvalidArguments(SECTION_UNAVAILABLE.to_string()));
            }
            let store = match section_id {
                Some(section_id) => self.memory_store.for_section(&project_id, &section_id),
                None => self.memory_store.for_project(&project_id),
            };
            return Ok(ResolvedMemoryAccess {
                session,
                store,
                project_key: Some(project_id.to_string()),
            });
        }

        if requested_scope == Some(MemoryScope::Section) {
            return Err(ToolError::InvalidArguments(SECTION_UNAVAILABLE.to_string()));
        }
        if explicit.is_some() {
            return Err(ToolError::InvalidArguments(
                "project_key requires the session to be assigned to that Project".to_string(),
            ));
        }
        if requested_scope == Some(MemoryScope::Project) {
            return Err(ToolError::InvalidArguments(
                "Project memory requires an assigned Project".to_string(),
            ));
        }
        Ok(ResolvedMemoryAccess {
            session,
            store: self.memory_store.clone(),
            project_key: None,
        })
    }
}

#[async_trait]
impl Tool for MemoryTool {
    fn name(&self) -> &str {
        "memory"
    }

    fn description(&self) -> &str {
        concat!(
            "Recall decisions and preferences. Remember or forget on explicit request. Use session_read for Session notes. ",
            "Start durable recall with a short lexical query and scope. Default compact top-3 results contain IDs and summaries, no bodies. ",
            "Answer a resolved historical lookup directly. Get only selected IDs when more context is needed. ",
            "Query before write/merge. Save one atomic confirmed fact with bounded tags, keywords and entities. ",
            "Bamboo is the trusted scope authority. Query the assigned Section first for its facts. Without a Section, keep Section-only context in Session notes. ",
            "Verify live state for changing or consequential facts. Unconfirmed reflect proposals expire. Use lessons for verified guidance. ",
            "Retrieval is embedding-free. Blank queries list records."
        )
    }

    fn parameters_schema(&self) -> serde_json::Value {
        json!({
            "type": "object",
            "properties": {
                "action": {
                    "type": "string",
                    "description": "Use session_read for this Session's notes. Durable query requires scope. The action get requires an id returned by query. Never store secrets or tokens.",
                    "enum": [
                        "reflect", "lessons",
                        "session_read",
                        "session_append",
                        "session_replace",
                        "session_clear",
                        "session_list_topics",
                        "query",
                        "get",
                        "find_duplicates",
                        "write",
                        "merge",
                        "split",
                        "consolidate",
                        "purge",
                        "inspect",
                        "rebuild",
                        "scan_blobs",
                        "scan_duplicates"
                    ]
                },
                "scope": {
                    "type": "string",
                    "enum": ["session", "project", "global", "section"],
                    "description": "Use the assigned section or project, or global across projects. Omit scope for session_read."
                },
                "granularity": {
                    "type": "string",
                    "enum": ["day", "week", "month", "quarter", "year"],
                    "description": "Optional temporal granularity for `write`, orthogonal to scope: day (today's working context), week (sprint), month, quarter (direction), year (long-term goals). Omit if the memory has no time horizon. Coarser granularities are prefix-cache friendly and recalled ahead of finer ones at equal relevance."
                },
                "project_key": {
                    "type": "string",
                    "description": "Optional assertion only. The trusted Session Project selects and authorizes Project memory; this value cannot grant access or switch projects."
                },
                "topic": {"type": "string"},
                "kind": {"type":"string","enum":["fact","preference","constraint","procedure","decision","lesson"],"description":"For reflect, supply scope, kind, title, content and triggers. Never include secrets or raw transcripts."},
                "triggers": {"type":"array","minItems":1,"maxItems":12,"items":{"type":"string","maxLength":96},"description":"Short terms that identify when a lesson applies."},
                "id": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": MAX_MEMORY_ID_LEN,
                    "description": "Actionable memory id returned by query; use get only for selected ids."
                },
                "aliases": {
                    "type": "array",
                    "maxItems": MAX_QUERY_ALIASES,
                    "items": {"type": "string", "minLength": 1},
                    "description": "Optional translations or alternate terms for this query only. Requires a nonblank query. The combined query including separator spaces is limited to 512 characters."
                },
                "query": {
                    "type": "string",
                    "maxLength": MAX_MEMORY_QUERY_CHARS,
                    "description": "Short, discriminative lexical keywords or entities. Omit/blank only for a bounded management listing; no embedding search is used."
                },
                "type": {"type": "string", "enum": ["user", "feedback", "project", "reference"]},
                "title": {
                    "type": "string",
                    "maxLength": MAX_MEMORY_TITLE_LEN,
                    "description": "Concise title for one atomic confirmed fact."
                },
                "content": {
                    "type": "string",
                    "description": "One atomic confirmed fact, not a transcript or speculative note. Verify live state instead of trusting stale memory."
                },
                "tags": {
                    "type": "array",
                    "maxItems": MAX_MEMORY_TAGS,
                    "items": {"type": "string", "maxLength": MAX_MEMORY_TAG_CHARS},
                    "description": "Bounded categorical labels."
                },
                "keywords": {
                    "type": "array",
                    "maxItems": MAX_EXPLICIT_MEMORY_KEYWORDS,
                    "items": {"type": "string", "maxLength": MAX_RETRIEVAL_TERM_CHARS},
                    "description": "Bounded multilingual lexical aliases supplied by the model; embeddings are neither accepted nor computed."
                },
                "entities": {
                    "type": "array",
                    "maxItems": MAX_EXPLICIT_MEMORY_ENTITIES,
                    "items": {"type": "string", "maxLength": MAX_RETRIEVAL_TERM_CHARS},
                    "description": "Bounded canonical names, products, projects, people, or other entities useful for lexical recall."
                },
                "pieces": {
                    "type": "array",
                    "minItems": 1,
                    "items": {
                        "type": "object",
                        "properties": {
                            "title": {"type": "string", "maxLength": MAX_MEMORY_TITLE_LEN},
                            "type": {"type": "string", "enum": ["user", "feedback", "project", "reference"]},
                            "content": {"type": "string"},
                            "tags": {
                                "type": "array",
                                "maxItems": MAX_MEMORY_TAGS,
                                "items": {"type": "string", "maxLength": MAX_MEMORY_TAG_CHARS}
                            },
                            "keywords": {
                                "type": "array",
                                "maxItems": MAX_EXPLICIT_MEMORY_KEYWORDS,
                                "items": {"type": "string", "maxLength": MAX_RETRIEVAL_TERM_CHARS}
                            },
                            "entities": {
                                "type": "array",
                                "maxItems": MAX_EXPLICIT_MEMORY_ENTITIES,
                                "items": {"type": "string", "maxLength": MAX_RETRIEVAL_TERM_CHARS}
                            }
                        },
                        "required": ["title", "content"]
                    },
                    "description": "Atomic replacement facts for split; each piece carries its own retrieval metadata."
                },
                "ids": {
                    "type": "array",
                    "minItems": 2,
                    "items": {"type": "string", "maxLength": MAX_MEMORY_ID_LEN}
                },
                "min_score": {"type": "number"},
                "filters": {
                    "type": "object",
                    "description": "Optional narrowing for `query`/`purge`. Each sub-filter is independent and defaults to unfiltered when omitted or empty.",
                    "properties": {
                        "type": {
                            "type": "array",
                            "items": {"type": "string", "enum": ["user", "feedback", "project", "reference"]},
                            "description": "Restrict results to these memory types. Omit for no type filtering."
                        },
                        "status": {
                            "type": "array",
                            "items": {"type": "string", "enum": ["active", "stale", "superseded", "contradicted", "archived"]},
                            "description": "Restrict results to these statuses. Omit for no status filtering."
                        },
                        "granularity": {
                            "type": "array",
                            "items": {
                                "type": "string",
                                "enum": ["day", "week", "month", "quarter", "year"]
                            },
                            "description": "Restrict results to these temporal granularities: day (today's working context), week (sprint), month, quarter (direction), year (long-term goals). This is a hard filter: a memory whose granularity doesn't appear in this list is excluded entirely, and a memory with no granularity never matches a non-empty filter here. Omit for no granularity filtering."
                        }
                    }
                },
                "options": {
                    "type": "object",
                    "properties": {
                        "limit": {
                            "type": "integer",
                            "minimum": 1,
                            "maximum": MAX_QUERY_LIMIT,
                            "default": DEFAULT_QUERY_LIMIT,
                            "description": "Omit for the compact default top-3 query result."
                        },
                        "max_chars": {"type": "integer", "minimum": 1, "maximum": MAX_MAX_CHARS},
                        "cursor": {"type": "string"},
                        "include_related": {"type": "boolean"},
                        "allow_merge_if_similar": {
                            "type": "boolean",
                            "description": "Write-only opt-in after query confirms an existing memory should absorb the fact."
                        }
                    }
                },
                "reason": {"type": "string"}
            },
            "required": ["action"]
        })
    }

    fn classify(&self, args: &serde_json::Value) -> ToolClass {
        let action = args
            .get("action")
            .and_then(|value| value.as_str())
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        match action.as_str() {
            "session_read"
            | "lessons"
            | "session_list_topics"
            | "query"
            | "get"
            | "find_duplicates"
            | "scan_blobs"
            | "scan_duplicates"
            | "inspect" => ToolClass::READONLY_PARALLEL,
            _ => ToolClass::MUTATING_SERIAL,
        }
    }

    async fn invoke(
        &self,
        args: serde_json::Value,
        ctx: ToolCtx,
    ) -> Result<ToolOutcome, ToolError> {
        let session_id = ctx.session_id().ok_or_else(|| {
            ToolError::Execution("memory requires a session_id in tool context".to_string())
        })?;

        if args.get("section_id").is_some() {
            return Err(ToolError::InvalidArguments(
                "section_id comes from Bamboo's server-side assignment. Select the scope with scope=section."
                    .to_string(),
            ));
        }
        if ctx.plan_read_only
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
        let parsed: MemoryArgs = serde_json::from_value(args).map_err(|error| {
            ToolError::InvalidArguments(format!("Invalid memory args: {error}"))
        })?;

        let result = match parsed {
            MemoryArgs::Reflect {
                scope,
                kind,
                title,
                content,
                triggers,
            } => {
                let scope = Self::parse_scope(Some(&scope))?;
                let access = self.resolve_memory_access(None, &ctx, Some(scope)).await?;
                let exp = bamboo_memory::memory_store::Experience {
                    kind,
                    title,
                    content,
                    triggers,
                };
                let data = access
                    .store
                    .reflect(scope, session_id, exp)
                    .await
                    .map_err(|err| ToolError::Execution(err.to_string()))?;
                access
                    .visibility()
                    .await?
                    .require(scope, &data.id, data.status)?;
                Ok(learning_result("reflect", data))
            }
            MemoryArgs::Lessons { scope, query } => {
                let scope = Self::parse_scope(Some(&scope))?;
                let access = self.resolve_memory_access(None, &ctx, Some(scope)).await?;
                let mut data = access
                    .store
                    .recall_lessons(scope, &query)
                    .await
                    .map_err(|err| ToolError::Execution(err.to_string()))?;
                if let Some(session) = access.session.as_deref() {
                    access
                        .store
                        .filter_once(session, &mut data)
                        .map_err(|err| ToolError::Execution(err.to_string()))?;
                }
                Ok(learning_result("lessons", data))
            }
            MemoryArgs::SessionRead { topic, options } => {
                let max_chars = options.and_then(|value| value.max_chars);
                execute_session_memory_action(
                    &self.memory_store,
                    session_id,
                    SessionMemoryAction::Read,
                    topic.as_deref(),
                    None,
                    max_chars,
                    MEMORY_SESSION_ACTION_NAMES,
                )
                .await
            }
            MemoryArgs::SessionAppend { topic, content } => {
                execute_session_memory_action(
                    &self.memory_store,
                    session_id,
                    SessionMemoryAction::Append,
                    topic.as_deref(),
                    Some(content.as_str()),
                    None,
                    MEMORY_SESSION_ACTION_NAMES,
                )
                .await
            }
            MemoryArgs::SessionReplace { topic, content } => {
                execute_session_memory_action(
                    &self.memory_store,
                    session_id,
                    SessionMemoryAction::Replace,
                    topic.as_deref(),
                    Some(content.as_str()),
                    None,
                    MEMORY_SESSION_ACTION_NAMES,
                )
                .await
            }
            MemoryArgs::SessionClear { topic } => {
                execute_session_memory_action(
                    &self.memory_store,
                    session_id,
                    SessionMemoryAction::Clear,
                    topic.as_deref(),
                    None,
                    None,
                    MEMORY_SESSION_ACTION_NAMES,
                )
                .await
            }
            MemoryArgs::SessionListTopics => {
                execute_session_memory_action(
                    &self.memory_store,
                    session_id,
                    SessionMemoryAction::ListTopics,
                    None,
                    None,
                    None,
                    MEMORY_SESSION_ACTION_NAMES,
                )
                .await
            }
            MemoryArgs::Query {
                scope,
                query,
                aliases,
                filters,
                project_key,
                options,
            } => {
                let scope = Self::parse_scope(Some(&scope))?;
                if scope == MemoryScope::Session {
                    return Err(ToolError::InvalidArguments(
                        "query supports durable scopes only; use session_read/session_list_topics for session scope"
                            .to_string(),
                    ));
                }
                let memory_access = self
                    .resolve_memory_access(project_key.as_deref(), &ctx, Some(scope))
                    .await?;
                let query = Self::query_with_aliases(query, aliases)?;
                let options = MemoryQueryOptions {
                    limit: options
                        .as_ref()
                        .and_then(|value| value.limit)
                        .map(|value| value.min(MAX_QUERY_LIMIT)),
                    max_chars: options
                        .as_ref()
                        .and_then(|value| value.max_chars)
                        .map(|value| value.min(MAX_MAX_CHARS)),
                    cursor: options.as_ref().and_then(|value| value.cursor.clone()),
                    include_related: options
                        .as_ref()
                        .and_then(|value| value.include_related)
                        .unwrap_or(false),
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
                    .map_err(|error| {
                        ToolError::Execution(format!("Failed to query memory: {error}"))
                    })?;
                memory_access.visibility().await?.query(&mut result);
                Ok(ToolResult {
                    success: true,
                    result: json!({
                        "action": "query",
                        "success": true,
                        "data": result,
                        "summary": bamboo_memory::memory_store::summary_json(result.returned_count, result.matched_count),
                        "warnings": [],
                    }).to_string(),
                    display_preference: Some("json".to_string()),
                    images: Vec::new(),
                })
            }
            MemoryArgs::Get {
                id,
                project_key,
                options,
            } => {
                let memory_access = self
                    .resolve_memory_access(project_key.as_deref(), &ctx, None)
                    .await?;
                let max_chars = options
                    .and_then(|value| value.max_chars)
                    .unwrap_or(MAX_MAX_CHARS)
                    .min(MAX_MAX_CHARS);
                let Some(mut doc) = memory_access
                    .store
                    .get_memory(id.trim(), memory_access.project_key.as_deref())
                    .await
                    .map_err(|error| {
                        ToolError::Execution(format!("Failed to get memory: {error}"))
                    })?
                else {
                    return Err(ToolError::Execution(format!(
                        "memory not found: {}",
                        id.trim()
                    )));
                };
                memory_access.visibility().await?.document(&mut doc)?;
                let (body, truncated) =
                    bamboo_memory::memory_store::truncate_chars(&doc.body, max_chars);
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
                Ok(ToolResult {
                    success: true,
                    result: json!({
                        "action": "get",
                        "id": doc.frontmatter.id,
                        "memory": {
                            "frontmatter": frontmatter,
                            "body": doc.body,
                            "path": doc.path,
                            "body_truncated": truncated,
                            "retrieval_metadata_truncated": retrieval_metadata_truncated,
                        }
                    })
                    .to_string(),
                    display_preference: Some("json".to_string()),
                    images: Vec::new(),
                })
            }
            MemoryArgs::Write {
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
            } => {
                let scope = Self::parse_scope(Some(&scope))?;
                if scope == MemoryScope::Session {
                    return Err(ToolError::InvalidArguments(
                        "write supports durable scopes only; use session_replace/session_append for session scope"
                            .to_string(),
                    ));
                }
                let granularity = Self::parse_granularity(granularity.as_deref())?;
                let memory_access = self
                    .resolve_memory_access(project_key.as_deref(), &ctx, Some(scope))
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
                    .map_err(|error| {
                        ToolError::Execution(format!("Failed to write memory: {error}"))
                    })?;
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
                Ok(ToolResult {
                    success: true,
                    result: result.to_string(),
                    display_preference: Some("json".to_string()),
                    images: Vec::new(),
                })
            }
            MemoryArgs::Merge {
                id,
                content,
                tags,
                keywords,
                entities,
                project_key,
                source_memory_ids,
                mode,
                reason,
            } => {
                let memory_access = self
                    .resolve_memory_access(project_key.as_deref(), &ctx, None)
                    .await?;
                memory_access.visibility().await?.require_ids(
                    std::iter::once(id.as_str())
                        .chain(source_memory_ids.iter().map(String::as_str)),
                )?;
                let mode = Self::parse_merge_mode(mode.as_deref())?;
                if matches!(mode.as_deref(), Some("contradict")) {
                    let Some(result) = memory_access
                        .store
                        .mark_memory_contradicted(
                            id.trim(),
                            memory_access.project_key.as_deref(),
                            &source_memory_ids,
                            reason.as_deref().or(Some(content.trim())),
                            Some(session_id),
                            "main-model",
                        )
                        .await
                        .map_err(|error| {
                            ToolError::Execution(format!("Failed to contradict memory: {error}"))
                        })?
                    else {
                        return Err(ToolError::Execution(format!(
                            "memory not found: {}",
                            id.trim()
                        )));
                    };
                    Ok(ToolResult {
                        success: true,
                        result: json!({
                            "action": "merge",
                            "mode": "contradict",
                            "data": result,
                        })
                        .to_string(),
                        display_preference: Some("json".to_string()),
                        images: Vec::new(),
                    })
                } else {
                    let Some(result) = memory_access
                        .store
                        .merge_memory_with_retrieval(
                            id.trim(),
                            memory_access.project_key.as_deref(),
                            &content,
                            &tags,
                            &MemoryRetrievalInput { keywords, entities },
                            Some(session_id),
                            "main-model",
                            &source_memory_ids,
                        )
                        .await
                        .map_err(|error| {
                            ToolError::Execution(format!("Failed to merge memory: {error}"))
                        })?
                    else {
                        return Err(ToolError::Execution(format!(
                            "memory not found: {}",
                            id.trim()
                        )));
                    };
                    Ok(ToolResult {
                        success: true,
                        result: json!({
                            "action": "merge",
                            "mode": mode.unwrap_or_else(|| "merge".to_string()),
                            "data": result,
                        })
                        .to_string(),
                        display_preference: Some("json".to_string()),
                        images: Vec::new(),
                    })
                }
            }
            MemoryArgs::FindDuplicates {
                scope,
                title,
                content,
                r#type,
                tags,
                keywords,
                entities,
                project_key,
                options,
            } => {
                let scope = Self::parse_scope(Some(&scope))?;
                if scope == MemoryScope::Session {
                    return Err(ToolError::InvalidArguments(
                        "find_duplicates supports durable scopes only".to_string(),
                    ));
                }
                let r#type = match r#type.as_deref() {
                    Some(value) => Some(Self::parse_type(value)?),
                    None => None,
                };
                let memory_access = self
                    .resolve_memory_access(project_key.as_deref(), &ctx, Some(scope))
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
                    .map_err(|error| {
                        ToolError::Execution(format!("Failed to find duplicates: {error}"))
                    })?;
                let visibility = memory_access.visibility().await?;
                candidates.retain(|item| visibility.allows(item.scope, &item.id));
                Ok(ToolResult {
                    success: true,
                    result: json!({
                        "action": "find_duplicates",
                        "candidates": candidates,
                    })
                    .to_string(),
                    display_preference: Some("json".to_string()),
                    images: Vec::new(),
                })
            }
            MemoryArgs::Split {
                id,
                project_key,
                pieces,
            } => {
                if pieces.is_empty() {
                    return Err(ToolError::InvalidArguments(
                        "split requires at least one piece".to_string(),
                    ));
                }
                let memory_access = self
                    .resolve_memory_access(project_key.as_deref(), &ctx, None)
                    .await?;
                memory_access
                    .visibility()
                    .await?
                    .require_ids(std::iter::once(id.as_str()))?;
                let mut split_pieces = Vec::with_capacity(pieces.len());
                let mut retrieval = Vec::with_capacity(pieces.len());
                for piece in pieces {
                    let r#type = match piece.r#type.as_deref() {
                        Some(value) => Some(Self::parse_type(value)?),
                        None => None,
                    };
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
                let missing = || ToolError::Execution(format!("memory not found: {id}"));
                let (scope, source_type) = memory_access
                    .maintenance_source(id, "Failed to split memory")
                    .await?
                    .ok_or_else(missing)?;
                // Jiandu resolves omitted types from the source. Validate the
                // whole batch and pass the approved effective types explicitly.
                for piece in &mut split_pieces {
                    let memory_type = piece.r#type.unwrap_or(source_type);
                    validate_new_durable_type(scope, memory_type)?;
                    piece.r#type = Some(memory_type);
                }
                let Some(result) = memory_access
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
                    .map_err(|error| {
                        ToolError::Execution(format!("Failed to split memory: {error}"))
                    })?
                else {
                    return Err(missing());
                };
                Ok(ToolResult {
                    success: true,
                    result: json!({
                        "action": "split",
                        "data": result,
                    })
                    .to_string(),
                    display_preference: Some("json".to_string()),
                    images: Vec::new(),
                })
            }
            MemoryArgs::ScanBlobs {
                scope,
                project_key,
                min_sections,
                options,
            } => {
                let scope = Self::parse_scope(Some(&scope))?;
                if scope == MemoryScope::Session {
                    return Err(ToolError::InvalidArguments(
                        "scan_blobs supports durable scopes only".to_string(),
                    ));
                }
                let memory_access = self
                    .resolve_memory_access(project_key.as_deref(), &ctx, Some(scope))
                    .await?;
                let min_sections = min_sections.unwrap_or(3);
                let limit = options
                    .and_then(|value| value.limit)
                    .unwrap_or(20)
                    .clamp(1, 200);
                let mut report = memory_access
                    .store
                    .scan_blob_candidates(
                        scope,
                        memory_access.project_key.as_deref(),
                        min_sections,
                        limit,
                    )
                    .await
                    .map_err(|error| {
                        ToolError::Execution(format!("Failed to scan blobs: {error}"))
                    })?;
                memory_access.visibility().await?.blobs(&mut report);
                Ok(ToolResult {
                    success: true,
                    result: json!({
                        "action": "scan_blobs",
                        "report": report,
                    })
                    .to_string(),
                    display_preference: Some("json".to_string()),
                    images: Vec::new(),
                })
            }
            MemoryArgs::ScanDuplicates {
                scope,
                project_key,
                min_score,
                options,
            } => {
                let scope = Self::parse_scope(Some(&scope))?;
                if scope == MemoryScope::Session {
                    return Err(ToolError::InvalidArguments(
                        "scan_duplicates supports durable scopes only".to_string(),
                    ));
                }
                let memory_access = self
                    .resolve_memory_access(project_key.as_deref(), &ctx, Some(scope))
                    .await?;
                let min_score = min_score.unwrap_or(0.6);
                let limit = options
                    .and_then(|value| value.limit)
                    .unwrap_or(20)
                    .clamp(1, 200);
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
                    .map_err(|error| {
                        ToolError::Execution(format!("Failed to scan duplicates: {error}"))
                    })?;
                memory_access.visibility().await?.duplicates(&mut report);
                Ok(ToolResult {
                    success: true,
                    result: json!({
                        "action": "scan_duplicates",
                        "report": report,
                    })
                    .to_string(),
                    display_preference: Some("json".to_string()),
                    images: Vec::new(),
                })
            }
            MemoryArgs::Consolidate {
                ids,
                title,
                content,
                r#type,
                tags,
                keywords,
                entities,
                project_key,
            } => {
                if ids.len() < 2 {
                    return Err(ToolError::InvalidArguments(
                        "consolidate requires at least two source memory ids".to_string(),
                    ));
                }
                let r#type = match r#type.as_deref() {
                    Some(value) => Some(Self::parse_type(value)?),
                    None => None,
                };
                let memory_access = self
                    .resolve_memory_access(project_key.as_deref(), &ctx, None)
                    .await?;
                memory_access
                    .visibility()
                    .await?
                    .require_ids(ids.iter().map(String::as_str))?;
                let ids: Vec<String> = ids.iter().map(|id| id.trim().to_string()).collect();
                let missing =
                    || ToolError::Execution("one or more source memories not found".to_string());
                // Jiandu inherits from the first distinct source. The first
                // requested ID is still first when duplicate IDs are removed.
                let (scope, source_type) = memory_access
                    .maintenance_source(&ids[0], "Failed to consolidate memories")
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
                let Some(result) = memory_access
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
                    .map_err(|error| {
                        ToolError::Execution(format!("Failed to consolidate memories: {error}"))
                    })?
                else {
                    return Err(missing());
                };
                Ok(ToolResult {
                    success: true,
                    result: json!({
                        "action": "consolidate",
                        "data": result,
                    })
                    .to_string(),
                    display_preference: Some("json".to_string()),
                    images: Vec::new(),
                })
            }
            MemoryArgs::Purge {
                id,
                scope,
                reason,
                project_key,
                filters,
                mode,
            } => {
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
                let requested_scope = match id {
                    Some(_)
                        if scope
                            .as_deref()
                            .is_some_and(|scope| scope.trim().eq_ignore_ascii_case("section")) =>
                    {
                        Some(MemoryScope::Section)
                    }
                    // Retain the legacy ID lookup when an older scope is also supplied.
                    Some(_) if scope.is_some() => Some(MemoryScope::Global),
                    Some(_) => None,
                    None => {
                        let scope = Self::parse_scope(scope.as_deref())?;
                        if scope == MemoryScope::Session {
                            return Err(ToolError::InvalidArguments(
                                "purge supports durable scopes only in v1".to_string(),
                            ));
                        }
                        Some(scope)
                    }
                };
                let memory_access = self
                    .resolve_memory_access(project_key.as_deref(), &ctx, requested_scope)
                    .await?;

                if let Some(id) = id {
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
                    let Some(doc) = archived.map_err(|error| {
                        ToolError::Execution(format!("Failed to purge memory: {error}"))
                    })?
                    else {
                        return Err(ToolError::Execution(format!("memory not found: {}", id)));
                    };
                    Ok(ToolResult {
                        success: true,
                        result: json!({
                            "action": "purge",
                            "id": doc.frontmatter.id,
                            "status": doc.frontmatter.status,
                        })
                        .to_string(),
                        display_preference: Some("json".to_string()),
                        images: Vec::new(),
                    })
                } else {
                    let scope = requested_scope.expect("batch purge scope was parsed");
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
                        .map_err(|error| {
                            ToolError::Execution(format!("Failed to purge memory: {error}"))
                        })?;
                    Ok(ToolResult {
                        success: true,
                        result: json!({
                            "action": "purge",
                            "data": result,
                        })
                        .to_string(),
                        display_preference: Some("json".to_string()),
                        images: Vec::new(),
                    })
                }
            }
            MemoryArgs::Inspect { scope, project_key } => {
                let scope = Self::parse_scope(Some(&scope))?;
                if scope == MemoryScope::Session {
                    return Err(ToolError::InvalidArguments(
                        "inspect supports durable scopes only in v1".to_string(),
                    ));
                }
                let memory_access = self
                    .resolve_memory_access(project_key.as_deref(), &ctx, Some(scope))
                    .await?;
                let mut result = memory_access
                    .store
                    .inspect_scope(scope, memory_access.project_key.as_deref())
                    .await
                    .map_err(|error| {
                        ToolError::Execution(format!("Failed to inspect memory: {error}"))
                    })?;
                let visibility = memory_access.visibility().await?;
                result.recent_ids.retain(|id| visibility.allows(scope, id));
                Ok(ToolResult {
                    success: true,
                    result: json!({
                        "action": "inspect",
                        "data": result,
                    })
                    .to_string(),
                    display_preference: Some("json".to_string()),
                    images: Vec::new(),
                })
            }
            MemoryArgs::Rebuild { scope, project_key } => {
                let scope = Self::parse_scope(Some(&scope))?;
                if scope == MemoryScope::Session {
                    return Err(ToolError::InvalidArguments(
                        "rebuild supports durable scopes only in v1".to_string(),
                    ));
                }
                let memory_access = self
                    .resolve_memory_access(project_key.as_deref(), &ctx, Some(scope))
                    .await?;
                memory_access
                    .store
                    .rebuild_scope(scope, memory_access.project_key.as_deref())
                    .await
                    .map_err(|error| {
                        ToolError::Execution(format!("Failed to rebuild memory artifacts: {error}"))
                    })?;
                let mut inspect = memory_access
                    .store
                    .inspect_scope(scope, memory_access.project_key.as_deref())
                    .await
                    .map_err(|error| {
                        ToolError::Execution(format!("Failed to inspect rebuilt memory: {error}"))
                    })?;
                let visibility = memory_access.visibility().await?;
                inspect.recent_ids.retain(|id| visibility.allows(scope, id));
                Ok(ToolResult {
                    success: true,
                    result: json!({
                        "action": "rebuild",
                        "scope": scope,
                        "project_key": memory_access.project_key,
                        "data": inspect,
                    })
                    .to_string(),
                    display_preference: Some("json".to_string()),
                    images: Vec::new(),
                })
            }
        }?;
        Ok(ToolOutcome::Completed(result))
    }
}
