//! Bamboo's typed client for the installed Jiandu memory plugin.

use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
use std::fmt::Write as _;
use std::io;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

mod protocol;
pub mod receipt;
pub mod shadow;
mod transport;
pub use protocol::*;
pub const OFFICIAL_JIANDU_JSON: &str = include_str!("../official-jiandu.json");

mod corrections;
mod dedup;
pub mod learning;
mod preview;
pub use corrections::{CorrectionAction, CorrectionItem, CorrectionStatus};
pub use preview::{
    EvidenceKind, EvidenceReview, LessonCheck, LessonDecision, LessonExamples, LessonPreview,
    LessonValidation, OutputComparison, PreviewAction, PreviewOutcome, ProcedureCorrection,
    SkillIntent, SkillPreview, SkillRef, SkillRollout, ValidationTier,
};
mod exposure;
pub use exposure::{ExposedLesson, LessonExposure};

/// Jiandu's inspection result plus Bamboo's flattened Dream timestamp.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryInspectResult {
    pub scope: MemoryScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_key: Option<String>,
    pub total_memories: usize,
    #[serde(default)]
    pub by_type: BTreeMap<String, usize>,
    #[serde(default)]
    pub by_status: BTreeMap<String, usize>,
    #[serde(default)]
    pub recent_ids: Vec<String>,
    #[serde(default)]
    pub view_files: Vec<String>,
    #[serde(default)]
    pub index_files: Vec<String>,
    #[serde(default)]
    pub state_files: Vec<String>,
    #[serde(default)]
    pub stale_candidate_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_reindex_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_dream_at: Option<String>,
    #[serde(default)]
    pub topic_paths: Vec<String>,
}

/// Process-level opt-in used by Bamboo launchers to isolate Jiandu state.
///
/// Library callers remain deterministic: [`MemoryStore::with_defaults`] does
/// not inspect this variable. Process entrypoints must resolve it explicitly
/// and inject the resulting store into every runtime and tool consumer.
pub const BAMBOO_JIANDU_DATA_DIR_ENV: &str = "BAMBOO_JIANDU_DATA_DIR";

/// Validated selection of Bamboo's process-wide Jiandu data root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JianduDataRoot {
    CanonicalDefault,
    Explicit(PathBuf),
}

impl JianduDataRoot {
    pub fn mode(&self) -> &'static str {
        match self {
            Self::CanonicalDefault => "default",
            Self::Explicit(_) => "explicit",
        }
    }

    pub fn into_path(self) -> PathBuf {
        match self {
            Self::CanonicalDefault => MemoryStore::default_data_dir(),
            Self::Explicit(root) => root,
        }
    }
}

/// Validate a launcher-provided Jiandu root without reading or mutating the
/// process environment. An explicitly configured value must be non-empty and
/// absolute so a managed launch cannot silently escape its run-owned root.
pub fn resolve_jiandu_data_root(explicit: Option<OsString>) -> Result<JianduDataRoot, String> {
    let Some(explicit) = explicit else {
        return Ok(JianduDataRoot::CanonicalDefault);
    };
    if explicit.is_empty() {
        return Err(format!(
            "{BAMBOO_JIANDU_DATA_DIR_ENV} must be a non-empty absolute path when set"
        ));
    }

    let root = PathBuf::from(explicit);
    if !root.is_absolute() {
        return Err(format!(
            "{BAMBOO_JIANDU_DATA_DIR_ENV} must be an absolute path when set"
        ));
    }
    Ok(JianduDataRoot::Explicit(root))
}

/// Host-owned installation policy for an explicit request to use Jiandu.
/// The host must recheck trust, removal and registration before installing.
#[async_trait::async_trait]
pub trait InteractiveActivation: Send + Sync {
    async fn ensure_jiandu(&self) -> io::Result<()>;
}

/// Bamboo-facing memory handle. Jiandu remains private so Bamboo callers cannot
/// bypass the facade's Project identity and inspection extensions.
#[derive(Debug, Clone)]
pub struct MemoryStore {
    store: transport::Client,
    exposures: exposure::RecentExposures,
    corrections: corrections::Corrections,
}

/// Jiandu 0.3.3 stores message IDs without durable role/content proof. Bamboo
/// therefore treats Session message coverage as unknown, including old records
/// and records whose maintenance has changed the actor. Keep the source Session,
/// memory identity and body; normalize only the returned view, never stored bytes.
fn with_unknown_session_ranges(mut document: DurableMemoryDocument) -> DurableMemoryDocument {
    for source in &mut document.frontmatter.sources {
        if source.kind == "session" {
            source.message_range.clear();
        }
    }
    document
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::with_defaults()
    }
}

impl MemoryStore {
    /// Compact, read-only discovery in the Host-authorized Project only.
    pub async fn query_project_sources_read_only(
        &self,
        project: &bamboo_domain::ProjectId,
        query: &str,
    ) -> io::Result<ProjectMemoryCandidates> {
        self.for_project(project)
            .store
            .call("query_project_sources_read_only", (query,))
            .await
    }

    /// Read the native exact adopted version without a Global/Session fallback.
    pub async fn read_project_source_read_only(
        &self,
        project: &bamboo_domain::ProjectId,
        memory_id: &str,
        content_version: &str,
    ) -> io::Result<ProjectMemoryRead> {
        self.for_project(project)
            .store
            .call(
                "read_project_source_read_only",
                (memory_id, content_version),
            )
            .await
    }

    /// The active Jiandu canonical root, including an explicitly selected root.
    /// External clients must share this root rather than guessing a default.
    pub fn data_dir(&self) -> PathBuf {
        self.store.root.clone()
    }

    /// Construct a Jiandu store rooted at an explicit data directory.
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            store: transport::Client::new(data_dir.into(), bamboo_config::bamboo_dir()),
            exposures: Default::default(),
            corrections: Default::default(),
        }
    }

    /// Bind the installation registry independently of the memory data root.
    pub fn with_plugin_home(
        mut self,
        home: PathBuf,
        config: std::sync::Arc<tokio::sync::RwLock<bamboo_config::Config>>,
    ) -> Self {
        self.store.rebind(home, config);
        self
    }

    /// Recheck the live modular authority before using an existing pipe.
    pub fn with_plugin_authority(
        mut self,
        facade: Option<std::sync::Arc<bamboo_config::ConfigFacade>>,
    ) -> Self {
        self.store.facade = facade;
        self
    }

    /// Allow this view and its Project and Section views to request a missing
    /// plugin. Give this only to explicit operations after binding the home.
    /// Keep the original store for background work and prompt construction.
    pub fn with_interactive_activation(
        mut self,
        activation: std::sync::Arc<dyn InteractiveActivation>,
    ) -> Self {
        self.store.activation = Some(activation);
        self
    }

    /// Check the current registration and policy without starting the plugin.
    /// The next operation independently authenticates its connection.
    pub async fn plugin_registered(&self) -> bool {
        self.store.registered().await
    }

    /// Wait for the trusted Jiandu registration before starting periodic
    /// maintenance. Waiting never installs a plugin. The host must cancel
    /// this wait on shutdown.
    pub async fn wait_for_plugin_registration(&self) {
        // Installation may complete in a separate process.
        use std::time::Duration;
        let mut delay = Duration::from_millis(250);
        while !self.plugin_registered().await {
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_secs(60));
        }
    }

    /// Construct the production store at the independent `~/.jiandu` root.
    pub fn with_defaults() -> Self {
        Self::new(Self::default_data_dir())
    }

    /// Resolve the canonical production data root used by [`Self::with_defaults`].
    pub fn default_data_dir() -> PathBuf {
        dirs::home_dir().map_or_else(|| PathBuf::from(".jiandu"), |home| home.join(".jiandu"))
    }

    /// Bind Project memory to Bamboo's first-class Project identity.
    pub fn for_project(&self, project_id: &bamboo_domain::ProjectId) -> Self {
        Self {
            store: self.store.bind(project_id, None),
            exposures: self.exposures.clone(),
            corrections: self.corrections.clone(),
        }
    }

    /// Bind Section memory after the Host has resolved its Project assignment.
    pub fn for_section(
        &self,
        project_id: &bamboo_domain::ProjectId,
        section_id: &SectionId,
    ) -> Self {
        Self {
            store: self.store.bind(project_id, Some(section_id)),
            exposures: self.exposures.clone(),
            corrections: self.corrections.clone(),
        }
    }

    pub async fn reflect(
        &self,
        scope: MemoryScope,
        session: &str,
        experience: Experience,
    ) -> io::Result<Reflection> {
        self.store
            .call::<Reflection>("reflect", (scope, session, experience))
            .await
    }

    pub async fn recall_lessons(&self, scope: MemoryScope, query: &str) -> io::Result<Vec<Lesson>> {
        let lessons = self
            .store
            .call::<Vec<Lesson>>("recall_lessons", (scope, query))
            .await?;
        self.filter_pending(scope, lessons).await
    }

    /// Optional prompt recall never queues behind an in-flight RPC. A
    /// cancelled turn cannot publish into a later prompt or leave a partial
    /// reply for an explicit Memory tool call.
    pub async fn prompt_lessons(&self, scope: MemoryScope, query: &str) -> io::Result<Vec<Lesson>> {
        let lessons = self.store.prompt_lessons(scope, query).await?;
        self.filter_pending(scope, lessons).await
    }

    /// Host decisions only. Do not expose evidence authority in MemoryTool.
    pub async fn record_feedback(
        &self,
        scope: MemoryScope,
        id: &str,
        event: &str,
        outcome: Feedback,
    ) -> io::Result<Reflection> {
        self.store
            .call::<Reflection>("record_feedback", (scope, id, event, outcome))
            .await
    }

    pub async fn maintain_learning(&self, scope: MemoryScope) -> io::Result<RetentionReport> {
        self.store
            .call::<RetentionReport>("maintain_learning", (scope,))
            .await
    }

    pub async fn read_session_topic(
        &self,
        session_id: &str,
        topic: &str,
    ) -> io::Result<Option<String>> {
        self.store
            .call::<Option<String>>("read_session_topic", (session_id, topic))
            .await
    }

    pub async fn write_session_topic(
        &self,
        session_id: &str,
        topic: &str,
        content: &str,
    ) -> io::Result<PathBuf> {
        self.store
            .call::<PathBuf>("write_session_topic", (session_id, topic, content))
            .await
    }

    pub async fn delete_session_topic(&self, session_id: &str, topic: &str) -> io::Result<bool> {
        self.store
            .call::<bool>("delete_session_topic", (session_id, topic))
            .await
    }

    pub async fn list_session_topics(&self, session_id: &str) -> io::Result<Vec<String>> {
        self.store
            .call::<Vec<String>>("list_session_topics", (session_id,))
            .await
    }

    pub async fn read_session_topics_with_content(
        &self,
        session_id: &str,
    ) -> io::Result<Vec<(String, String)>> {
        self.store
            .call::<Vec<(String, String)>>("read_session_topics_with_content", (session_id,))
            .await
    }

    pub async fn read_session_state(&self, session_id: &str) -> io::Result<SessionState> {
        self.store
            .call::<SessionState>("read_session_state", (session_id,))
            .await
    }

    pub async fn mark_session_extracted(
        &self,
        session_id: &str,
        extracted_at: &str,
    ) -> io::Result<()> {
        self.store
            .call::<()>("mark_session_extracted", (session_id, extracted_at))
            .await
    }

    pub async fn read_memory_view(
        &self,
        scope: MemoryScope,
        project_key: Option<&str>,
    ) -> io::Result<Option<String>> {
        self.store
            .call::<Option<String>>("read_memory_view", (scope, project_key))
            .await
    }

    /// Project orientation for model requests. Management views also list
    /// superseded, contradicted, and archived records.
    pub async fn read_project_prompt_index(&self, project_key: &str) -> io::Result<Option<String>> {
        use DurableMemoryStatus::{Active, Stale};
        let scope = MemoryScope::Project;
        let key = Some(project_key);
        let Some(index) = self
            .store
            .call::<Option<LexicalIndex>>("read_lexical_index", (scope, key))
            .await?
        else {
            return Ok(None);
        };
        let mut items = index
            .items
            .into_iter()
            .filter(|item| {
                item.scope == scope
                    && item.project_key.as_deref() == key
                    && matches!(item.status, Active | Stale)
            })
            .peekable();
        if items.peek().is_none() {
            return Ok(None);
        }
        let mut content = format!("# Jiandu Memory Index (Project: {project_key})\n\n");
        for item in items {
            let _ = writeln!(
                content,
                "- `{}` {} [{} / {}] updated {}",
                item.id,
                item.title,
                item.r#type.as_str(),
                item.status.as_str(),
                item.updated_at
            );
            if !item.summary.is_empty() {
                let (summary, _) = truncate_chars(&item.summary, 160);
                let _ = writeln!(content, "  - {summary}");
            }
        }
        Ok(Some(content))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn query_scope(
        &self,
        scope: MemoryScope,
        project_key: Option<&str>,
        query: Option<&str>,
        filter_types: Option<&HashSet<DurableMemoryType>>,
        filter_statuses: Option<&HashSet<DurableMemoryStatus>>,
        filter_granularity: Option<&HashSet<TemporalGranularity>>,
        options: &MemoryQueryOptions,
    ) -> io::Result<MemoryQueryResult> {
        self.store
            .call::<MemoryQueryResult>(
                "query_scope",
                (
                    scope,
                    project_key,
                    query,
                    filter_types,
                    filter_statuses,
                    filter_granularity,
                    options,
                ),
            )
            .await
    }

    pub async fn inspect_scope(
        &self,
        scope: MemoryScope,
        project_key: Option<&str>,
    ) -> io::Result<MemoryInspectResult> {
        let result = self
            .store
            .call::<NativeInspectResult>("inspect_scope", (scope, project_key))
            .await?;
        let last_dream_at = if scope == MemoryScope::Session {
            None
        } else {
            self.store
                .call::<DreamReadResult>("read_dream_snapshot", (scope, project_key))
                .await?
                .snapshot
                .map(|snapshot| snapshot.generated_at)
        };

        Ok(MemoryInspectResult {
            scope: result.scope,
            project_key: result.project_key,
            total_memories: result.total_memories,
            by_type: result.by_type,
            by_status: result.by_status,
            recent_ids: result.recent_ids,
            view_files: result.view_files,
            index_files: result.index_files,
            state_files: result.state_files,
            stale_candidate_count: result.stale_candidate_count,
            last_reindex_at: result.last_reindex_at,
            last_dream_at,
            topic_paths: result.topic_paths,
        })
    }

    pub async fn get_memory(
        &self,
        id: &str,
        preferred_project_key: Option<&str>,
    ) -> io::Result<Option<DurableMemoryDocument>> {
        self.store
            .call::<Option<DurableMemoryDocument>>("get_memory", (id, preferred_project_key))
            .await
            .map(|document| document.map(with_unknown_session_ranges))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn write_memory(
        &self,
        scope: MemoryScope,
        project_key: Option<&str>,
        r#type: DurableMemoryType,
        title: &str,
        content: &str,
        tags: &[String],
        session_id: Option<&str>,
        actor: &str,
        allow_merge_if_similar: bool,
        granularity: Option<TemporalGranularity>,
    ) -> io::Result<DurableMemoryDocument> {
        self.store
            .call::<DurableMemoryDocument>(
                "write_memory",
                (
                    scope,
                    project_key,
                    r#type,
                    title,
                    content,
                    tags,
                    session_id,
                    actor,
                    allow_merge_if_similar,
                    granularity,
                ),
            )
            .await
            .map(with_unknown_session_ranges)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn write_memory_with_retrieval(
        &self,
        scope: MemoryScope,
        project_key: Option<&str>,
        r#type: DurableMemoryType,
        title: &str,
        content: &str,
        tags: &[String],
        retrieval: &MemoryRetrievalInput,
        session_id: Option<&str>,
        actor: &str,
        allow_merge_if_similar: bool,
        granularity: Option<TemporalGranularity>,
    ) -> io::Result<DurableMemoryDocument> {
        self.store
            .call::<DurableMemoryDocument>(
                "write_memory_with_retrieval",
                (
                    scope,
                    project_key,
                    r#type,
                    title,
                    content,
                    tags,
                    retrieval,
                    session_id,
                    actor,
                    allow_merge_if_similar,
                    granularity,
                ),
            )
            .await
            .map(with_unknown_session_ranges)
    }

    pub async fn archive_memory(
        &self,
        id: &str,
        preferred_project_key: Option<&str>,
        mode: DurableMemoryStatus,
        reason: Option<&str>,
    ) -> io::Result<Option<DurableMemoryDocument>> {
        self.store
            .call::<Option<DurableMemoryDocument>>(
                "archive_memory",
                (id, preferred_project_key, mode, reason),
            )
            .await
            .map(|document| document.map(with_unknown_session_ranges))
    }

    pub async fn archive_section_memory(
        &self,
        id: &str,
        mode: DurableMemoryStatus,
        reason: Option<&str>,
    ) -> io::Result<Option<DurableMemoryDocument>> {
        self.store
            .call::<Option<DurableMemoryDocument>>("archive_section_memory", (id, mode, reason))
            .await
            .map(|document| document.map(with_unknown_session_ranges))
    }

    pub async fn split_memory(
        &self,
        id: &str,
        preferred_project_key: Option<&str>,
        pieces: &[MemorySplitPiece],
        session_id: Option<&str>,
        actor: &str,
    ) -> io::Result<Option<MemorySplitResult>> {
        self.store
            .call::<Option<MemorySplitResult>>(
                "split_memory",
                (id, preferred_project_key, pieces, session_id, actor),
            )
            .await
    }

    pub async fn split_memory_with_retrieval(
        &self,
        id: &str,
        preferred_project_key: Option<&str>,
        pieces: &[MemorySplitPiece],
        retrieval: &[MemoryRetrievalInput],
        session_id: Option<&str>,
        actor: &str,
    ) -> io::Result<Option<MemorySplitResult>> {
        self.store
            .call::<Option<MemorySplitResult>>(
                "split_memory_with_retrieval",
                (
                    id,
                    preferred_project_key,
                    pieces,
                    retrieval,
                    session_id,
                    actor,
                ),
            )
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn find_duplicate_candidates(
        &self,
        scope: MemoryScope,
        project_key: Option<&str>,
        r#type: Option<DurableMemoryType>,
        title: &str,
        content: &str,
        tags: &[String],
        limit: usize,
    ) -> io::Result<Vec<MemoryDuplicateCandidate>> {
        self.store
            .call::<Vec<MemoryDuplicateCandidate>>(
                "find_duplicate_candidates",
                (scope, project_key, r#type, title, content, tags, limit),
            )
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn find_duplicate_candidates_with_retrieval(
        &self,
        scope: MemoryScope,
        project_key: Option<&str>,
        r#type: Option<DurableMemoryType>,
        title: &str,
        content: &str,
        tags: &[String],
        retrieval: &MemoryRetrievalInput,
        limit: usize,
    ) -> io::Result<Vec<MemoryDuplicateCandidate>> {
        self.store
            .call::<Vec<MemoryDuplicateCandidate>>(
                "find_duplicate_candidates_with_retrieval",
                (
                    scope,
                    project_key,
                    r#type,
                    title,
                    content,
                    tags,
                    retrieval,
                    limit,
                ),
            )
            .await
    }

    pub async fn scan_blob_candidates(
        &self,
        scope: MemoryScope,
        project_key: Option<&str>,
        min_appended_sections: usize,
        limit: usize,
    ) -> io::Result<BlobScanReport> {
        self.store
            .call::<BlobScanReport>(
                "scan_blob_candidates",
                (scope, project_key, min_appended_sections, limit),
            )
            .await
    }

    pub async fn scan_duplicate_clusters(
        &self,
        scope: MemoryScope,
        project_key: Option<&str>,
        min_score: f64,
        max_members_per_cluster: usize,
        limit: usize,
    ) -> io::Result<DuplicateScanReport> {
        self.store
            .call::<DuplicateScanReport>(
                "scan_duplicate_clusters",
                (
                    scope,
                    project_key,
                    min_score,
                    max_members_per_cluster,
                    limit,
                ),
            )
            .await
    }

    pub async fn consolidate_memories(
        &self,
        ids: &[String],
        preferred_project_key: Option<&str>,
        merged: &MemorySplitPiece,
        session_id: Option<&str>,
        actor: &str,
    ) -> io::Result<Option<MemoryConsolidateResult>> {
        self.store
            .call::<Option<MemoryConsolidateResult>>(
                "consolidate_memories",
                (ids, preferred_project_key, merged, session_id, actor),
            )
            .await
    }

    pub async fn consolidate_memories_with_retrieval(
        &self,
        ids: &[String],
        preferred_project_key: Option<&str>,
        merged: &MemorySplitPiece,
        retrieval: &MemoryRetrievalInput,
        session_id: Option<&str>,
        actor: &str,
    ) -> io::Result<Option<MemoryConsolidateResult>> {
        self.store
            .call::<Option<MemoryConsolidateResult>>(
                "consolidate_memories_with_retrieval",
                (
                    ids,
                    preferred_project_key,
                    merged,
                    retrieval,
                    session_id,
                    actor,
                ),
            )
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn purge_memories(
        &self,
        scope: MemoryScope,
        project_key: Option<&str>,
        filter_types: Option<&HashSet<DurableMemoryType>>,
        filter_statuses: Option<&HashSet<DurableMemoryStatus>>,
        filter_granularity: Option<&HashSet<TemporalGranularity>>,
        mode: DurableMemoryStatus,
        reason: Option<&str>,
    ) -> io::Result<MemoryPurgeResult> {
        self.store
            .call::<MemoryPurgeResult>(
                "purge_memories",
                (
                    scope,
                    project_key,
                    filter_types,
                    filter_statuses,
                    filter_granularity,
                    mode,
                    reason,
                ),
            )
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn mark_memory_contradicted(
        &self,
        id: &str,
        preferred_project_key: Option<&str>,
        contradicted_by_ids: &[String],
        reason: Option<&str>,
        session_id: Option<&str>,
        actor: &str,
    ) -> io::Result<Option<MemoryContradictionResult>> {
        self.store
            .call::<Option<MemoryContradictionResult>>(
                "mark_memory_contradicted",
                (
                    id,
                    preferred_project_key,
                    contradicted_by_ids,
                    reason,
                    session_id,
                    actor,
                ),
            )
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn merge_memory(
        &self,
        id: &str,
        preferred_project_key: Option<&str>,
        content: &str,
        tags: &[String],
        session_id: Option<&str>,
        actor: &str,
        source_memory_ids: &[String],
    ) -> io::Result<Option<MemoryMergeResult>> {
        self.store
            .call::<Option<MemoryMergeResult>>(
                "merge_memory",
                (
                    id,
                    preferred_project_key,
                    content,
                    tags,
                    session_id,
                    actor,
                    source_memory_ids,
                ),
            )
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn merge_memory_with_retrieval(
        &self,
        id: &str,
        preferred_project_key: Option<&str>,
        content: &str,
        tags: &[String],
        retrieval: &MemoryRetrievalInput,
        session_id: Option<&str>,
        actor: &str,
        source_memory_ids: &[String],
    ) -> io::Result<Option<MemoryMergeResult>> {
        self.store
            .call::<Option<MemoryMergeResult>>(
                "merge_memory_with_retrieval",
                (
                    id,
                    preferred_project_key,
                    content,
                    tags,
                    retrieval,
                    session_id,
                    actor,
                    source_memory_ids,
                ),
            )
            .await
    }

    pub async fn rebuild_scope(
        &self,
        scope: MemoryScope,
        project_key: Option<&str>,
    ) -> io::Result<()> {
        self.store
            .call::<()>("rebuild_scope", (scope, project_key))
            .await
    }

    pub async fn current_scope_generation(
        &self,
        scope: MemoryScope,
        project_key: Option<&str>,
    ) -> io::Result<String> {
        self.store
            .call::<String>("current_scope_generation", (scope, project_key))
            .await
    }

    pub async fn read_dream_snapshot(
        &self,
        scope: MemoryScope,
        project_key: Option<&str>,
    ) -> io::Result<DreamReadResult> {
        self.store
            .call::<DreamReadResult>("read_dream_snapshot", (scope, project_key))
            .await
    }

    pub async fn publish_dream_snapshot(
        &self,
        scope: MemoryScope,
        project_key: Option<&str>,
        source_generation: &str,
        content: &str,
    ) -> io::Result<DreamSnapshot> {
        self.store
            .call::<DreamSnapshot>(
                "publish_dream_snapshot",
                (scope, project_key, source_generation, content),
            )
            .await
    }

    pub async fn list_memory_documents(
        &self,
        scope: MemoryScope,
        project_key: Option<&str>,
    ) -> io::Result<Vec<DurableMemoryDocument>> {
        self.store
            .call::<Vec<DurableMemoryDocument>>("list_memory_documents", (scope, project_key))
            .await
            .map(|documents| {
                documents
                    .into_iter()
                    .map(with_unknown_session_ranges)
                    .collect()
            })
    }

    pub async fn count_scope_memories(
        &self,
        scope: MemoryScope,
        project_key: Option<&str>,
    ) -> io::Result<usize> {
        self.store
            .call::<usize>("count_scope_memories", (scope, project_key))
            .await
    }

    pub async fn enforce_scope_capacity(
        &self,
        scope: MemoryScope,
        project_key: Option<&str>,
        capacity: usize,
        max_archivals: usize,
    ) -> io::Result<Vec<String>> {
        self.store
            .call::<Vec<String>>(
                "enforce_scope_capacity",
                (scope, project_key, capacity, max_archivals),
            )
            .await
    }

    pub async fn expire_stale_granularity(
        &self,
        scope: MemoryScope,
        project_key: Option<&str>,
    ) -> io::Result<Vec<String>> {
        self.store
            .call::<Vec<String>>("expire_stale_granularity", (scope, project_key))
            .await
    }
}

#[cfg(test)]
mod data_root_tests {
    use super::{resolve_jiandu_data_root, JianduDataRoot, BAMBOO_JIANDU_DATA_DIR_ENV};
    use std::ffi::OsString;
    use std::path::PathBuf;

    #[test]
    fn absent_override_selects_the_canonical_default() {
        assert_eq!(
            resolve_jiandu_data_root(None).unwrap(),
            JianduDataRoot::CanonicalDefault
        );
    }

    #[test]
    fn absolute_override_is_preserved_exactly() {
        let root = std::env::temp_dir().join("bamboo-explicit-jiandu-root");
        assert!(root.is_absolute());
        assert_eq!(
            resolve_jiandu_data_root(Some(root.clone().into_os_string())).unwrap(),
            JianduDataRoot::Explicit(root)
        );
    }

    #[test]
    fn empty_override_fails_closed() {
        let error = resolve_jiandu_data_root(Some(OsString::new())).unwrap_err();
        assert!(error.contains(BAMBOO_JIANDU_DATA_DIR_ENV));
        assert!(error.contains("non-empty absolute path"));
    }

    #[test]
    fn relative_override_fails_closed() {
        let error =
            resolve_jiandu_data_root(Some(OsString::from(PathBuf::from("relative/jiandu"))))
                .unwrap_err();
        assert!(error.contains(BAMBOO_JIANDU_DATA_DIR_ENV));
        assert!(error.contains("absolute path"));
    }
}

/// Apply Bamboo's prompt scope policy before ranking or model reranking.
pub async fn shortlist_relevant_memories(
    store: &MemoryStore,
    project_key: Option<&str>,
    query: &str,
    options: &MemoryRecallOptions,
) -> io::Result<Vec<MemoryRecallCandidate>> {
    store
        .store
        .call("shortlist_scoped", (project_key, query, options))
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn prompt_index_without_lexical_index_excludes_misplaced_topic() {
        let directory = tempdir().unwrap();
        let store = MemoryStore::new(directory.path());
        let local = bamboo_domain::ProjectId::parse("local-prompt-index-fixture").unwrap();
        let foreign = bamboo_domain::ProjectId::parse("foreign-prompt-index-fixture").unwrap();
        let document = write_durable(
            &store.for_project(&foreign),
            MemoryScope::Project,
            Some(foreign.as_str()),
            "Foreign decision",
            "FOREIGN_PROJECT_MUST_NOT_REACH_PROMPT",
        )
        .await;
        let local = store.for_project(&local);
        let key = Some("local-prompt-index-fixture");
        let misplaced = PathBuf::from(
            document
                .path
                .to_str()
                .unwrap()
                .replace(foreign.as_str(), "local-prompt-index-fixture"),
        );
        assert_ne!(misplaced, document.path);
        std::fs::create_dir_all(misplaced.parent().unwrap()).unwrap();
        std::fs::copy(document.path, misplaced).unwrap();
        assert!(local
            .read_project_prompt_index(key.unwrap())
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn prompt_recall_keeps_global_reference_and_excludes_legacy_project_fact() {
        let directory = tempdir().unwrap();
        let store = MemoryStore::new(directory.path());
        let scope = MemoryScope::Global;
        let legacy = write_durable(
            &store,
            scope,
            None,
            "Cedar rollout",
            "A project-specific rollout.",
        )
        .await;
        let reference = write_durable(
            &store,
            scope,
            None,
            "Cedar conventions",
            "A shared reference.",
        )
        .await;
        // Reproduce the lexical index of a Global store written by an older host.
        let index_path = directory
            .path()
            .join("memory/v1/scopes/global/indexes/lexical.json");
        let mut index: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&index_path).unwrap()).unwrap();
        let item = index["items"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|item| item["id"] == legacy.frontmatter.id)
            .unwrap();
        item["type"] = serde_json::json!("project");
        std::fs::write(index_path, serde_json::to_vec(&index).unwrap()).unwrap();

        let recall =
            shortlist_relevant_memories(&store, None, "cedar", &MemoryRecallOptions::default())
                .await
                .unwrap();
        assert_eq!(recall.len(), 1);
        assert_eq!(recall[0].id, reference.frontmatter.id);
    }

    async fn write_durable(
        store: &MemoryStore,
        scope: MemoryScope,
        project_key: Option<&str>,
        title: &str,
        body: &str,
    ) -> DurableMemoryDocument {
        store
            .write_memory(
                scope,
                project_key,
                if scope == MemoryScope::Project {
                    DurableMemoryType::Project
                } else {
                    DurableMemoryType::Reference
                },
                title,
                body,
                &["facade-test".to_string()],
                Some("session-test"),
                "facade-test",
                false,
                None,
            )
            .await
            .expect("write durable memory")
    }

    #[test]
    fn default_root_is_dot_jiandu_under_home() {
        let expected =
            dirs::home_dir().map_or_else(|| PathBuf::from(".jiandu"), |home| home.join(".jiandu"));
        assert_eq!(MemoryStore::default_data_dir(), expected);
    }

    #[tokio::test]
    async fn session_global_and_typed_project_round_trip_with_scope_isolation() {
        let directory = tempdir().expect("tempdir");
        let store = MemoryStore::new(directory.path());

        store
            .write_session_topic("session_1", DEFAULT_SESSION_TOPIC, "session note")
            .await
            .expect("write session note");
        assert_eq!(
            store
                .read_session_topic("session_1", DEFAULT_SESSION_TOPIC)
                .await
                .expect("read session note")
                .as_deref(),
            Some("session note")
        );

        let global = write_durable(
            &store,
            MemoryScope::Global,
            None,
            "Global decision",
            "Prefer deterministic lexical memory.",
        )
        .await;

        let project_id =
            bamboo_domain::ProjectId::parse("project_alpha").expect("valid Bamboo ProjectId");
        let project_store = store.for_project(&project_id);
        let project = write_durable(
            &project_store,
            MemoryScope::Project,
            Some(project_id.as_str()),
            "Project decision",
            "Project alpha uses the Jiandu facade.",
        )
        .await;

        assert!(project
            .path
            .starts_with(directory.path().join("projects/project_alpha/memory/v1")));
        assert_eq!(
            store
                .get_memory(&global.frontmatter.id, None)
                .await
                .expect("read global")
                .expect("global exists")
                .body,
            global.body
        );
        assert!(
            store
                .get_memory(&project.frontmatter.id, None)
                .await
                .expect("unscoped lookup")
                .is_none(),
            "unscoped lookup must not scan Projects"
        );
        assert!(project_store
            .get_memory(&project.frontmatter.id, Some(project_id.as_str()))
            .await
            .expect("typed Project lookup")
            .is_some());

        let other_id =
            bamboo_domain::ProjectId::parse("project_beta").expect("valid Bamboo ProjectId");
        assert!(store
            .for_project(&other_id)
            .get_memory(&project.frontmatter.id, Some(other_id.as_str()))
            .await
            .expect("unrelated Project lookup")
            .is_none());
    }

    #[tokio::test]
    async fn legacy_session_ranges_are_unknown_without_rewriting_memory() {
        let directory = tempdir().expect("tempdir");
        let store = MemoryStore::new(directory.path());
        let project_id = bamboo_domain::ProjectId::parse("legacy_ranges").unwrap();
        for scope in [MemoryScope::Global, MemoryScope::Project] {
            let (store, project_key) = if scope == MemoryScope::Project {
                (store.for_project(&project_id), Some(project_id.as_str()))
            } else {
                (store.clone(), None)
            };
            // Seed the previously persisted Jiandu format directly. Actor changes
            // during maintenance cannot make ID-only Session coverage reliable.
            let mut legacy = store
                .write_memory_with_retrieval(
                    scope,
                    project_key,
                    DurableMemoryType::Reference,
                    "Legacy source",
                    "Preserve this user memory.",
                    &[],
                    &MemoryRetrievalInput::default(),
                    Some("legacy-session"),
                    "user",
                    false,
                    None,
                )
                .await
                .unwrap();
            legacy.frontmatter.sources[0]
                .message_range
                .push("edited-or-deleted-message".into());
            let yaml = serde_yaml::to_string(&legacy.frontmatter).unwrap();
            std::fs::write(&legacy.path, format!("---\n{yaml}---\n\n{}\n", legacy.body)).unwrap();
            let bytes_before = tokio::fs::read(&legacy.path).await.unwrap();
            let mut expected = legacy.clone();
            expected.frontmatter.sources[0].message_range.clear();
            assert_eq!(
                store
                    .get_memory(&legacy.frontmatter.id, project_key)
                    .await
                    .unwrap(),
                Some(expected.clone()),
            );
            assert_eq!(
                store
                    .list_memory_documents(scope, project_key)
                    .await
                    .unwrap(),
                vec![expected],
            );
            assert_eq!(tokio::fs::read(&legacy.path).await.unwrap(), bytes_before);
            let archived = store
                .archive_memory(
                    &legacy.frontmatter.id,
                    project_key,
                    DurableMemoryStatus::Archived,
                    Some("test archive"),
                )
                .await
                .unwrap()
                .unwrap();
            assert!(archived.frontmatter.sources[0].message_range.is_empty());
            assert_eq!(archived.frontmatter.sources[0].id, "legacy-session");
            assert_eq!(archived.body, legacy.body);
        }
    }

    #[tokio::test]
    async fn inspect_reads_dream_timestamp_from_the_same_scope() {
        let directory = tempdir().expect("tempdir");
        let store = MemoryStore::new(directory.path());
        write_durable(
            &store,
            MemoryScope::Global,
            None,
            "Global fact",
            "Global memory remains separate.",
        )
        .await;

        let global_generation = store
            .current_scope_generation(MemoryScope::Global, None)
            .await
            .expect("global generation");
        let global_dream = store
            .publish_dream_snapshot(
                MemoryScope::Global,
                None,
                &global_generation,
                "Global orientation",
            )
            .await
            .expect("publish global Dream");

        let project_id =
            bamboo_domain::ProjectId::parse("project_dream").expect("valid Bamboo ProjectId");
        let project_store = store.for_project(&project_id);
        write_durable(
            &project_store,
            MemoryScope::Project,
            Some(project_id.as_str()),
            "Project fact",
            "Project memory remains separate.",
        )
        .await;

        let before_project_dream = project_store
            .inspect_scope(MemoryScope::Project, Some(project_id.as_str()))
            .await
            .expect("inspect Project before Dream");
        assert_eq!(before_project_dream.last_dream_at, None);

        let project_generation = project_store
            .current_scope_generation(MemoryScope::Project, Some(project_id.as_str()))
            .await
            .expect("Project generation");
        let project_dream = project_store
            .publish_dream_snapshot(
                MemoryScope::Project,
                Some(project_id.as_str()),
                &project_generation,
                "Project orientation",
            )
            .await
            .expect("publish Project Dream");

        assert_eq!(
            store
                .inspect_scope(MemoryScope::Global, None)
                .await
                .expect("inspect Global")
                .last_dream_at,
            Some(global_dream.generated_at)
        );
        assert_eq!(
            project_store
                .inspect_scope(MemoryScope::Project, Some(project_id.as_str()))
                .await
                .expect("inspect Project")
                .last_dream_at,
            Some(project_dream.generated_at)
        );
    }

    #[tokio::test]
    async fn dream_cold_success_stale_and_failed_cas_preserve_prior_snapshot() {
        let directory = tempdir().expect("tempdir");
        let store = MemoryStore::new(directory.path());

        let cold = store
            .read_dream_snapshot(MemoryScope::Global, None)
            .await
            .expect("read cold Dream");
        assert!(cold.snapshot.is_none());
        assert!(!cold.stale);

        let initial = store
            .publish_dream_snapshot(
                MemoryScope::Global,
                None,
                &cold.current_generation,
                "Initial complete orientation",
            )
            .await
            .expect("publish initial Dream");
        let fresh = store
            .read_dream_snapshot(MemoryScope::Global, None)
            .await
            .expect("read fresh Dream");
        assert_eq!(fresh.snapshot.as_ref(), Some(&initial));
        assert!(!fresh.stale);

        write_durable(
            &store,
            MemoryScope::Global,
            None,
            "Concurrent fact",
            "Canonical memory changed after synthesis began.",
        )
        .await;
        let stale = store
            .read_dream_snapshot(MemoryScope::Global, None)
            .await
            .expect("read stale Dream");
        assert!(stale.stale);
        assert_eq!(stale.snapshot.as_ref(), Some(&initial));

        let error = store
            .publish_dream_snapshot(
                MemoryScope::Global,
                None,
                &cold.current_generation,
                "Must not replace the complete snapshot",
            )
            .await
            .expect_err("stale generation must fail CAS");
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(
            store
                .read_dream_snapshot(MemoryScope::Global, None)
                .await
                .expect("read preserved Dream")
                .snapshot,
            Some(initial)
        );
    }

    #[tokio::test]
    async fn rebuild_preserves_a_complete_dream_snapshot() {
        let directory = tempdir().expect("tempdir");
        let store = MemoryStore::new(directory.path());
        write_durable(
            &store,
            MemoryScope::Global,
            None,
            "Rebuild fact",
            "Derived indexes can rebuild without replacing Dream.",
        )
        .await;
        let generation = store
            .current_scope_generation(MemoryScope::Global, None)
            .await
            .expect("generation");
        let dream = store
            .publish_dream_snapshot(
                MemoryScope::Global,
                None,
                &generation,
                "Stable complete orientation",
            )
            .await
            .expect("publish Dream");

        store
            .rebuild_scope(MemoryScope::Global, None)
            .await
            .expect("rebuild scope");
        let after = store
            .read_dream_snapshot(MemoryScope::Global, None)
            .await
            .expect("read Dream after rebuild");
        assert!(!after.stale);
        assert_eq!(after.snapshot, Some(dream));
    }
}
