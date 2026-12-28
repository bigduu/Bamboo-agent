//! Deserialization types for the unified `memory` tool arguments.

use std::collections::HashSet;

use serde::Deserialize;

use bamboo_memory::memory_store::{DurableMemoryStatus, DurableMemoryType, TemporalGranularity};

pub(super) type FilterTypeSet = (
    Option<HashSet<DurableMemoryType>>,
    Option<HashSet<DurableMemoryStatus>>,
    Option<HashSet<TemporalGranularity>>,
);

#[derive(Debug, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub(super) enum MemoryArgs {
    Reflect {
        scope: String,
        kind: bamboo_memory::memory_store::LearningKind,
        title: String,
        content: String,
        triggers: Vec<String>,
    },
    Lessons {
        scope: String,
        query: String,
    },
    SessionRead {
        #[serde(default)]
        topic: Option<String>,
        #[serde(default)]
        options: Option<MemoryActionOptions>,
    },
    SessionAppend {
        #[serde(default)]
        topic: Option<String>,
        content: String,
    },
    SessionReplace {
        #[serde(default)]
        topic: Option<String>,
        content: String,
    },
    SessionClear {
        #[serde(default)]
        topic: Option<String>,
    },
    SessionListTopics,
    Query(Query),
    Get(Get),
    Write(Write),
    Merge(Merge),
    Split(Split),
    FindDuplicates(FindDuplicates),
    ScanBlobs(ScanBlobs),
    ScanDuplicates(ScanDuplicates),
    Consolidate(Consolidate),
    Purge(Purge),
    Inspect {
        scope: String,
        #[serde(default)]
        project_key: Option<String>,
    },
    Rebuild {
        scope: String,
        #[serde(default)]
        project_key: Option<String>,
    },
}

#[derive(Debug, Deserialize)]
pub(super) struct Query {
    pub(super) scope: String,
    #[serde(default)]
    pub(super) query: Option<String>,
    #[serde(default)]
    pub(super) aliases: Vec<String>,
    #[serde(default)]
    pub(super) filters: Option<QueryFilters>,
    #[serde(default)]
    pub(super) project_key: Option<String>,
    #[serde(default)]
    pub(super) options: Option<MemoryActionOptions>,
}

#[derive(Debug, Deserialize)]
pub(super) struct Get {
    pub(super) id: String,
    #[serde(default)]
    pub(super) project_key: Option<String>,
    #[serde(default)]
    pub(super) options: Option<MemoryActionOptions>,
}

#[derive(Debug, Deserialize)]
pub(super) struct Write {
    pub(super) scope: String,
    #[serde(rename = "type")]
    pub(super) r#type: String,
    pub(super) title: String,
    pub(super) content: String,
    #[serde(default)]
    pub(super) tags: Vec<String>,
    #[serde(default)]
    pub(super) keywords: Vec<String>,
    #[serde(default)]
    pub(super) entities: Vec<String>,
    #[serde(default)]
    pub(super) project_key: Option<String>,
    /// Optional temporal granularity (day/week/month/quarter/year). Orthogonal
    /// to `scope`; omitted means the memory carries no temporal dimension.
    #[serde(default)]
    pub(super) granularity: Option<String>,
    #[serde(default)]
    pub(super) options: Option<WriteOptions>,
}

#[derive(Debug, Deserialize)]
pub(super) struct Merge {
    pub(super) id: String,
    pub(super) content: String,
    #[serde(default)]
    pub(super) tags: Vec<String>,
    #[serde(default)]
    pub(super) keywords: Vec<String>,
    #[serde(default)]
    pub(super) entities: Vec<String>,
    #[serde(default)]
    pub(super) project_key: Option<String>,
    #[serde(default)]
    pub(super) source_memory_ids: Vec<String>,
    #[serde(default)]
    pub(super) mode: Option<String>,
    #[serde(default)]
    pub(super) reason: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct Split {
    pub(super) id: String,
    #[serde(default)]
    pub(super) project_key: Option<String>,
    pub(super) pieces: Vec<SplitPiece>,
}

#[derive(Debug, Deserialize)]
pub(super) struct FindDuplicates {
    pub(super) scope: String,
    pub(super) title: String,
    #[serde(default)]
    pub(super) content: Option<String>,
    #[serde(rename = "type", default)]
    pub(super) r#type: Option<String>,
    #[serde(default)]
    pub(super) tags: Vec<String>,
    #[serde(default)]
    pub(super) keywords: Vec<String>,
    #[serde(default)]
    pub(super) entities: Vec<String>,
    #[serde(default)]
    pub(super) project_key: Option<String>,
    #[serde(default)]
    pub(super) options: Option<MemoryActionOptions>,
}

#[derive(Debug, Deserialize)]
pub(super) struct ScanBlobs {
    pub(super) scope: String,
    #[serde(default)]
    pub(super) project_key: Option<String>,
    #[serde(default)]
    pub(super) min_sections: Option<usize>,
    #[serde(default)]
    pub(super) options: Option<MemoryActionOptions>,
}

#[derive(Debug, Deserialize)]
pub(super) struct ScanDuplicates {
    pub(super) scope: String,
    #[serde(default)]
    pub(super) project_key: Option<String>,
    #[serde(default)]
    pub(super) min_score: Option<f64>,
    #[serde(default)]
    pub(super) options: Option<MemoryActionOptions>,
}

#[derive(Debug, Deserialize)]
pub(super) struct Consolidate {
    pub(super) ids: Vec<String>,
    pub(super) title: String,
    pub(super) content: String,
    #[serde(rename = "type", default)]
    pub(super) r#type: Option<String>,
    #[serde(default)]
    pub(super) tags: Vec<String>,
    #[serde(default)]
    pub(super) keywords: Vec<String>,
    #[serde(default)]
    pub(super) entities: Vec<String>,
    #[serde(default)]
    pub(super) project_key: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct Purge {
    #[serde(default)]
    pub(super) id: Option<String>,
    #[serde(default)]
    pub(super) scope: Option<String>,
    #[serde(default)]
    pub(super) reason: Option<String>,
    #[serde(default)]
    pub(super) project_key: Option<String>,
    #[serde(default)]
    pub(super) filters: Option<QueryFilters>,
    #[serde(default)]
    pub(super) mode: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
pub(super) struct MemoryActionOptions {
    #[serde(default)]
    pub(super) limit: Option<usize>,
    #[serde(default)]
    pub(super) max_chars: Option<usize>,
    #[serde(default)]
    pub(super) cursor: Option<String>,
    #[serde(default)]
    pub(super) include_related: Option<bool>,
}

#[derive(Debug, Deserialize, Default)]
pub(super) struct QueryFilters {
    #[serde(default)]
    pub(super) r#type: Vec<String>,
    #[serde(default)]
    pub(super) status: Vec<String>,
    /// Optional temporal-granularity filter (day/week/month/quarter/year). Shared
    /// by `query` and `purge`. Empty/omitted = no filtering (back-compat); a
    /// memory with no granularity never matches a non-empty filter (issue #61
    /// phase 2 recall filtering, the "只看本周的 memory" ask).
    #[serde(default)]
    pub(super) granularity: Vec<String>,
}

#[derive(Debug, Deserialize, Default)]
pub(super) struct WriteOptions {
    #[serde(default)]
    pub(super) allow_merge_if_similar: Option<bool>,
}

#[derive(Debug, Deserialize)]
pub(super) struct SplitPiece {
    pub(super) title: String,
    #[serde(rename = "type", default)]
    pub(super) r#type: Option<String>,
    pub(super) content: String,
    #[serde(default)]
    pub(super) tags: Vec<String>,
    #[serde(default)]
    pub(super) keywords: Vec<String>,
    #[serde(default)]
    pub(super) entities: Vec<String>,
}
