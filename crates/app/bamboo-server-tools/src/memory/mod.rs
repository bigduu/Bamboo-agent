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
mod discovery;
mod documents;
mod maintenance;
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
    async fn inspect_visible(
        &self,
        scope: MemoryScope,
        operation: &'static str,
    ) -> Result<bamboo_memory::memory_store::MemoryInspectResult, ToolError> {
        let mut report = self
            .store
            .inspect_scope(scope, self.project_key.as_deref())
            .await
            .map_err(store_error(operation))?;
        self.visibility().await?.inspect(&mut report);
        Ok(report)
    }

    async fn maintenance_source(
        &self,
        id: &str,
        operation: &'static str,
    ) -> Result<Option<(MemoryScope, DurableMemoryType)>, ToolError> {
        // Resolve through the same authorized locator order as the mutation.
        // An assigned Project alone does not make a Global source Project-scoped.
        self.store
            .get_memory(id, self.project_key.as_deref())
            .await
            .map(|source| source.map(|doc| (doc.frontmatter.scope, doc.frontmatter.r#type)))
            .map_err(store_error(operation))
    }
}

fn data_result(action: &str, data: impl serde::Serialize) -> ToolResult {
    json_result(json!({"action":action,"data":data}))
}

fn json_result(payload: serde_json::Value) -> ToolResult {
    ToolResult {
        success: true,
        result: payload.to_string(),
        display_preference: Some("json".into()),
        images: Vec::new(),
    }
}

fn store_error(operation: &'static str) -> impl FnOnce(std::io::Error) -> ToolError {
    move |error| ToolError::Execution(format!("Failed to {operation}: {error}"))
}

fn not_found(id: &str) -> ToolError {
    ToolError::Execution(format!("memory not found: {id}"))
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
    let original_tags = std::mem::take(&mut doc.frontmatter.tags);
    let original_keywords = std::mem::take(&mut doc.frontmatter.retrieval.keywords);
    let original_entities = std::mem::take(&mut doc.frontmatter.retrieval.entities);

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

        let parsed = Self::parse_arguments(args, ctx.plan_read_only)?;
        let note = |action, topic: Option<String>, content: Option<String>, max_chars| async move {
            execute_session_memory_action(
                &self.memory_store,
                session_id,
                action,
                topic.as_deref(),
                content.as_deref(),
                max_chars,
                MEMORY_SESSION_ACTION_NAMES,
            )
            .await
        };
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
                Ok(data_result("reflect", data))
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
                Ok(data_result("lessons", data))
            }
            MemoryArgs::SessionRead { topic, options } => {
                note(
                    SessionMemoryAction::Read,
                    topic,
                    None,
                    options.and_then(|o| o.max_chars),
                )
                .await
            }
            MemoryArgs::SessionAppend { topic, content } => {
                note(SessionMemoryAction::Append, topic, Some(content), None).await
            }
            MemoryArgs::SessionReplace { topic, content } => {
                note(SessionMemoryAction::Replace, topic, Some(content), None).await
            }
            MemoryArgs::SessionClear { topic } => {
                note(SessionMemoryAction::Clear, topic, None, None).await
            }
            MemoryArgs::SessionListTopics => {
                note(SessionMemoryAction::ListTopics, None, None, None).await
            }
            MemoryArgs::Query(args) => self.query(&ctx, args).await,
            MemoryArgs::Get(args) => self.get(&ctx, args).await,
            MemoryArgs::Write(args) => self.write(&ctx, session_id, args).await,
            MemoryArgs::Merge(args) => self.merge(&ctx, session_id, args).await,
            MemoryArgs::FindDuplicates(args) => self.find_duplicates(&ctx, args).await,
            MemoryArgs::Split(args) => self.split(&ctx, session_id, args).await,
            MemoryArgs::ScanBlobs(args) => self.scan_blobs(&ctx, args).await,
            MemoryArgs::ScanDuplicates(args) => self.scan_duplicates(&ctx, args).await,
            MemoryArgs::Consolidate(args) => self.consolidate(&ctx, session_id, args).await,
            MemoryArgs::Purge(args) => self.purge(&ctx, args).await,
            MemoryArgs::Inspect { scope, project_key } => {
                let scope = Self::durable_scope(
                    Some(&scope),
                    "inspect supports durable scopes only in v1",
                )?;
                let memory_access = self
                    .resolve_memory_access(project_key.as_deref(), &ctx, Some(scope))
                    .await?;
                let result = memory_access
                    .inspect_visible(scope, "inspect memory")
                    .await?;
                Ok(data_result("inspect", result))
            }
            MemoryArgs::Rebuild { scope, project_key } => {
                let scope = Self::durable_scope(
                    Some(&scope),
                    "rebuild supports durable scopes only in v1",
                )?;
                let memory_access = self
                    .resolve_memory_access(project_key.as_deref(), &ctx, Some(scope))
                    .await?;
                memory_access
                    .store
                    .rebuild_scope(scope, memory_access.project_key.as_deref())
                    .await
                    .map_err(store_error("rebuild memory artifacts"))?;
                let inspect = memory_access
                    .inspect_visible(scope, "inspect rebuilt memory")
                    .await?;
                Ok(json_result(json!({
                    "action": "rebuild",
                    "scope": scope,
                    "project_key": memory_access.project_key,
                    "data": inspect,
                })))
            }
        }?;
        Ok(ToolOutcome::Completed(result))
    }
}
