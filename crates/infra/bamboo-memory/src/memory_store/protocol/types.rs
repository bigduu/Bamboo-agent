//! Serialized requests and results. Only fields consumed by Bamboo are
//! decoded from lexical index responses.

use std::collections::BTreeMap;
use std::path::PathBuf;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::SectionId;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LearningKind {
    Fact,
    Preference,
    Constraint,
    Procedure,
    Decision,
    Lesson,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Experience {
    pub kind: LearningKind,
    pub title: String,
    /// One actionable observation, never a transcript.
    pub content: String,
    pub triggers: Vec<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Feedback {
    Confirmed,
    Verified,
    Failed,
    Corrected,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LearningEvidence {
    pub kind: LearningKind,
    pub triggers: Vec<String>,
    pub first_seen: DateTime<Utc>,
    pub last_verified: Option<DateTime<Utc>>,
    pub half_life_days: Option<u32>,
    pub successes: u32,
    pub failures: u32,
    pub confirmed: bool,
    // Hash host identifiers to avoid copying session/event names into prompts.
    observations: Vec<String>,
    outcomes: BTreeMap<String, Feedback>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Reflection {
    pub id: String,
    pub experience: Experience,
    /// None means short-term only, outside all durable views.
    pub status: Option<DurableMemoryStatus>,
    pub observations: usize,
    pub successes: u32,
    pub failures: u32,
    pub expires_at: Option<DateTime<Utc>>,
}

/// Host-v1 feedback capability. Neither serializable nor printable.
#[derive(Deserialize)]
pub struct GuardedReflection {
    #[serde(flatten)]
    pub reflection: Reflection,
    pub generation: String,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Lesson {
    pub id: String,
    /// Opaque Jiandu revision for host feedback. Legacy reads have no revision.
    /// Never serialize it into the model-facing lessons tool result.
    #[serde(default, skip_serializing)]
    pub generation: Option<String>,
    pub scope: MemoryScope,
    pub title: String,
    pub content: String,
    pub score: f64,
}

impl std::fmt::Debug for Lesson {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Lesson")
            .field("scope", &self.scope)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RetentionReport {
    pub expired: usize,
    pub stale: usize,
    pub archived: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemoryRecallCandidate {
    pub id: String,
    pub title: String,
    pub score: f64,
    pub scope: MemoryScope,
    pub project_key: Option<String>,
    pub status: DurableMemoryStatus,
    pub updated_at: String,
    pub summary: String,
    pub granularity: Option<TemporalGranularity>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryRecallOptions {
    pub shortlist_limit: usize,
    pub include_global_fallback: bool,
    pub max_candidates_per_scope: usize,
}

impl Default for MemoryRecallOptions {
    fn default() -> Self {
        Self {
            shortlist_limit: 3,
            include_global_fallback: true,
            max_candidates_per_scope: 20,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum MemoryScope {
    Session,
    Project,
    Global,
    Section,
}

impl MemoryScope {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Session => "session",
            Self::Project => "project",
            Self::Global => "global",
            Self::Section => "section",
        }
    }
}

/// Independent time horizon attached to a memory, when provided.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum TemporalGranularity {
    /// Finest granularity. Highest churn, fastest to go stale (debugging notes,
    /// today's working context). Least prefix-cache friendly → ranks last.
    Day,
    /// Sprint-level / weekly priorities and progress.
    Week,
    /// Monthly decisions and phase summaries.
    Month,
    /// Quarter-level direction, large refactor plans.
    Quarter,
    /// Coarsest granularity. Lowest churn, longest-lived (long-term goals, system
    /// evolution). Most prefix-cache friendly → ranks first.
    Year,
}

impl TemporalGranularity {
    /// Host prompt prefixes prefer coarser, less volatile notes.
    pub fn cache_stability_rank(granularity: Option<Self>) -> u8 {
        match granularity {
            None => 0,
            Some(Self::Year) => 1,
            Some(Self::Quarter) => 2,
            Some(Self::Month) => 3,
            Some(Self::Week) => 4,
            Some(Self::Day) => 5,
        }
    }

    pub fn is_high_churn(granularity: Option<Self>) -> bool {
        Self::cache_stability_rank(granularity) > Self::cache_stability_rank(Some(Self::Month))
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Day => "day",
            Self::Week => "week",
            Self::Month => "month",
            Self::Quarter => "quarter",
            Self::Year => "year",
        }
    }

    /// Parse a case-insensitive granularity token. Returns `None` for unknown values
    /// so callers can decide whether to error or fall back to the default.
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "day" => Some(Self::Day),
            "week" => Some(Self::Week),
            "month" => Some(Self::Month),
            "quarter" => Some(Self::Quarter),
            "year" => Some(Self::Year),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum DurableMemoryType {
    User,
    Feedback,
    Project,
    Reference,
}

impl DurableMemoryType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Feedback => "feedback",
            Self::Project => "project",
            Self::Reference => "reference",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum DurableMemoryStatus {
    Active,
    Stale,
    Superseded,
    Contradicted,
    Archived,
}

impl DurableMemoryStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Stale => "stale",
            Self::Superseded => "superseded",
            Self::Contradicted => "contradicted",
            Self::Archived => "archived",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CreatedBy {
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct DurableMemorySource {
    pub kind: String,
    pub id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    /// Ordered unique message IDs in the host-provided input, not an inclusive
    /// interval or proof that the resulting claim is true. Empty means unknown.
    pub message_range: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct DurableMemoryRelations {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub supersedes: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub contradicted_by: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub related: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct DurableMemoryRetrieval {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub keywords: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub entities: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_accessed_at: Option<String>,
}

/// Optional lexical hints supplied by the calling model while it already has
/// semantic context. The store bounds, normalizes, and expands these with its
/// deterministic fallback extraction; no model/provider call happens here.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryRetrievalInput {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub keywords: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub entities: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DurableMemoryFrontmatter {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub learning: Option<LearningEvidence>,
    pub id: String,
    pub title: String,
    #[serde(rename = "type")]
    pub r#type: DurableMemoryType,
    pub scope: MemoryScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub section_id: Option<SectionId>,
    /// Optional temporal granularity (day/week/month/quarter/year). Orthogonal to
    /// `scope`; omitted values deserialize to `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub granularity: Option<TemporalGranularity>,
    pub status: DurableMemoryStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub freshness: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// None means unknown/unconfirmed. Legacy high/medium/low values remain
    /// readable as historical ratings, never proof of host/user confirmation.
    pub confidence: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub created_by: CreatedBy,
    pub updated_by: CreatedBy,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sources: Vec<DurableMemorySource>,
    #[serde(default)]
    pub relations: DurableMemoryRelations,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default)]
    pub retrieval: DurableMemoryRetrieval,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DurableMemoryDocument {
    pub frontmatter: DurableMemoryFrontmatter,
    pub body: String,
    pub path: PathBuf,
}

/// One host-generated, scope-local orientation snapshot derived from canonical
/// durable memory. Dream is never a canonical memory record and is deliberately
/// absent from lexical indexes and memory lifecycle operations.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DreamSnapshot {
    pub scope: MemoryScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub section_id: Option<SectionId>,
    pub generated_at: String,
    pub source_generation: String,
    pub content: String,
}

/// Current Dream orientation plus the canonical-memory generation against
/// which freshness is evaluated. A missing snapshot is a normal cold state.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DreamReadResult {
    pub scope: MemoryScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_key: Option<String>,
    pub current_generation: String,
    pub stale: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<DreamSnapshot>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionState {
    pub version: u32,
    pub session_id: String,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_extracted_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_compacted_at: Option<String>,
    #[serde(default)]
    pub topics: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryQueryOptions {
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub max_chars: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(default)]
    pub include_related: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MemoryQueryItem {
    pub id: String,
    pub title: String,
    #[serde(rename = "type")]
    pub r#type: DurableMemoryType,
    pub scope: MemoryScope,
    pub status: DurableMemoryStatus,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub granularity: Option<TemporalGranularity>,
    pub relevance: f64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub related_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub section_id: Option<SectionId>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct MemoryQueryResult {
    pub items: Vec<MemoryQueryItem>,
    pub returned_count: usize,
    pub matched_count: usize,
    pub truncated: bool,
    pub remaining_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct NativeInspectResult {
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
    #[serde(default)]
    pub topic_paths: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryMergeResult {
    pub merged_id: String,
    pub target_scope: MemoryScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_key: Option<String>,
    #[serde(default)]
    pub changed: bool,
    #[serde(default)]
    pub appended: bool,
    #[serde(default)]
    pub tags_updated: bool,
    #[serde(default)]
    pub superseded_ids: Vec<String>,
    pub path: PathBuf,
}

/// One atomic piece produced when splitting a multi-topic "blob" memory.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemorySplitPiece {
    pub title: String,
    pub r#type: Option<DurableMemoryType>,
    pub content: String,
    pub tags: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemorySplitResult {
    pub source_id: String,
    pub target_scope: MemoryScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_key: Option<String>,
    pub new_ids: Vec<String>,
}

/// A lexically-similar existing memory surfaced for duplicate review. Produced by
/// `find_duplicate_candidates`; never auto-merged — the caller (an LLM) judges
/// whether it is the same fact and then writes/merges/splits explicitly.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MemoryDuplicateCandidate {
    pub id: String,
    pub title: String,
    pub r#type: DurableMemoryType,
    pub scope: MemoryScope,
    pub score: f64,
    pub snippet: String,
}

/// One memory flagged by the deterministic blob prefilter (no LLM involved).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BlobScanItem {
    pub id: String,
    pub title: String,
    /// Number of `---`-separated sections beyond the first (merge accretions).
    pub appended_sections: usize,
    pub body_chars: usize,
    pub over_cap: bool,
}

/// Deterministic prefilter report: which active memories look like multi-topic /
/// transcript "blobs" and are worth LLM-driven split. Free to compute; this is the
/// always-on, zero-cost half of the gardener.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BlobScanReport {
    pub scope: MemoryScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_key: Option<String>,
    pub scanned: usize,
    pub flagged: usize,
    pub threshold: usize,
    pub items: Vec<BlobScanItem>,
}

/// One member of a near-duplicate cluster surfaced by the deterministic dedup
/// prefilter (no LLM involved).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DuplicateClusterMember {
    pub id: String,
    pub title: String,
    pub r#type: DurableMemoryType,
    pub snippet: String,
}

/// A group of active memories that look like near-duplicates of each other
/// (pairwise content-keyword Jaccard ≥ threshold). NEVER auto-merged — the caller
/// (an LLM) judges whether they are the same fact and then consolidates explicitly.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DuplicateCluster {
    pub members: Vec<DuplicateClusterMember>,
    /// Highest pairwise similarity within the cluster (worst-first ranking signal).
    pub max_score: f64,
}

/// Deterministic dedup prefilter report: clusters of near-duplicate active
/// memories worth LLM-driven consolidation. Free to compute; the always-on,
/// zero-cost half of the dedup gardener.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DuplicateScanReport {
    pub scope: MemoryScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_key: Option<String>,
    pub scanned: usize,
    /// Total active memories that landed in some cluster.
    pub clustered: usize,
    pub threshold: f64,
    pub clusters: Vec<DuplicateCluster>,
}

/// Result of consolidating N near-duplicate memories into one canonical memory.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryConsolidateResult {
    pub new_id: String,
    pub target_scope: MemoryScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_key: Option<String>,
    pub superseded_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryPurgeResult {
    pub scope: MemoryScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_key: Option<String>,
    pub mode: DurableMemoryStatus,
    pub matched_count: usize,
    #[serde(default)]
    pub updated_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryContradictionResult {
    pub target_id: String,
    pub target_scope: MemoryScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_key: Option<String>,
    #[serde(default)]
    pub changed: bool,
    #[serde(default)]
    pub contradicted_ids: Vec<String>,
    #[serde(default)]
    pub missing_ids: Vec<String>,
    pub path: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LexicalIndex {
    pub items: Vec<LexicalIndexItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LexicalIndexItem {
    pub id: String,
    pub title: String,
    pub scope: MemoryScope,
    pub project_key: Option<String>,
    #[serde(default)]
    pub section_id: Option<SectionId>,
    pub r#type: DurableMemoryType,
    pub status: DurableMemoryStatus,
    pub updated_at: String,
    pub summary: String,
}
