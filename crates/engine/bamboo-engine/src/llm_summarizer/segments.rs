//! Durable, per-session map results. The ordered reducer still receives the
//! current instructions, previous summary and live context on every attempt.
use super::{LlmSummarizer, SourceUnit, SummaryRequestBudget};
use bamboo_domain::storage::{Storage, SummarySegment, SummarySegmentScope};
use bamboo_domain::Session;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration;

const CACHE_IO: Duration = Duration::from_millis(750);
type DigestKey = [u8; 32];

pub(crate) struct SegmentHistory {
    storage: Option<Arc<dyn Storage>>,
    scope: SummarySegmentScope,
    route: Option<DigestKey>,
    prose_only: bool,
    reused: Option<Arc<AtomicUsize>>,
}

impl SegmentHistory {
    pub(crate) fn new(
        storage: Option<Arc<dyn Storage>>,
        session: &Session,
        route: Option<DigestKey>,
        prose_only: bool,
        reused: Option<Arc<AtomicUsize>>,
    ) -> Option<Self> {
        Some(Self {
            storage,
            scope: SummarySegmentScope::for_session(session)?,
            route,
            prose_only,
            reused,
        })
    }

    pub(super) fn identity(&self) -> (&DigestKey, Option<DigestKey>, bool) {
        (self.scope.generation(), self.route, self.prose_only)
    }

    pub(super) fn prose_only(&self) -> bool {
        self.prose_only
    }

    pub(super) async fn load(
        &self,
        summarizer: &LlmSummarizer,
        budget: &SummaryRequestBudget,
    ) -> Option<Loaded> {
        // The absolute target belongs to the final reducer. A map's own
        // target and all source provenance are in its exact prompt digest.
        let key = serde_json::to_vec(&(
            "summary-map-v1",
            self.route?,
            self.prose_only,
            &summarizer.model,
            summarizer
                .llm
                .default_compression_reasoning_effort(&summarizer.model),
            &summarizer.custom_instructions,
            budget.context_window_tokens,
            budget.context_window_is_estimate,
            budget.max_input_tokens,
            budget.max_output_tokens,
            budget.safety_margin_tokens,
            budget.safe_window_percent,
            budget.target_ratio.to_bits(),
        ))
        .ok()?;
        let namespace: DigestKey = Sha256::digest(key).into();
        let Ok(Ok(rows)) = tokio::time::timeout(
            CACHE_IO,
            self.storage.as_ref()?.load_summary_segments(&self.scope),
        )
        .await
        else {
            return None;
        };
        // Parents share the bounded session sidecar and its generation checks,
        // but must never influence source packing or overwrite a map slot.
        let mut hash = Sha256::new();
        hash.update(b"summary-rollup-v1");
        hash.update(namespace);
        // The final full/incremental mode never enters an intermediate
        // prompt. Idle workers lack that future mode and prior summary.
        let parent_namespace: DigestKey = hash.finalize().into();
        let (parents, leaves): (Vec<_>, Vec<_>) = rows
            .into_iter()
            .partition(|r| r.namespace == parent_namespace);
        let records = leaves
            .into_iter()
            .filter(|r| r.namespace == namespace && r.units > 0 && !r.content.trim().is_empty())
            .map(|r| (r.start, r))
            .collect();
        Some(Loaded {
            namespace,
            records,
            parent_namespace,
            parents: parents.into_iter().map(|row| (row.start, row)).collect(),
            write_failed: AtomicBool::new(false),
        })
    }

    pub(super) fn hit(&self) {
        if let Some(n) = &self.reused {
            n.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(super) async fn save(
        &self,
        loaded: &Loaded,
        chunk: &[SourceUnit],
        prompt: DigestKey,
        content: &str,
    ) {
        let Some(storage) = &self.storage else { return };
        if loaded.write_failed.load(Ordering::Relaxed) {
            return;
        }
        let segment = SummarySegment {
            namespace: loaded.namespace,
            start: start_key(&chunk[0]),
            units: chunk.len(),
            prompt,
            content: content.into(),
        };
        self.write(storage, loaded, segment).await;
    }

    pub(super) async fn save_parent(
        &self,
        loaded: &Loaded,
        start: DigestKey,
        prompt: DigestKey,
        count: usize,
        content: &str,
    ) {
        let Some(storage) = &self.storage else { return };
        if loaded.write_failed.load(Ordering::Relaxed) {
            return;
        }
        self.write(
            storage,
            loaded,
            SummarySegment {
                namespace: loaded.parent_namespace,
                start,
                prompt,
                units: count,
                content: content.into(),
            },
        )
        .await;
    }

    async fn write(&self, storage: &Arc<dyn Storage>, loaded: &Loaded, segment: SummarySegment) {
        // Cache failure must not reject an otherwise valid summary.
        if !matches!(
            tokio::time::timeout(CACHE_IO, storage.save_summary_segment(&self.scope, segment))
                .await,
            Ok(Ok(()))
        ) {
            // Avoid a separate storage timeout for every remaining part.
            loaded.write_failed.store(true, Ordering::Relaxed);
            tracing::debug!("summary segment persistence unavailable");
        }
    }
}

fn start_key(unit: &SourceUnit) -> DigestKey {
    let mut hash = Sha256::new();
    hash.update(unit.first_message_id.as_bytes());
    hash.update((unit.continuation_part as u64).to_be_bytes());
    hash.finalize().into()
}

pub(super) struct Loaded {
    namespace: DigestKey,
    records: HashMap<DigestKey, SummarySegment>,
    parent_namespace: DigestKey,
    parents: HashMap<DigestKey, SummarySegment>,
    write_failed: AtomicBool,
}

impl Loaded {
    pub(super) fn has_parents(&self) -> bool {
        !self.parents.is_empty()
    }

    pub(super) fn parent(&self, start: DigestKey, prompt: DigestKey, count: usize) -> Option<&str> {
        let row = self.parents.get(&start)?;
        (row.prompt == prompt && row.units == count && !row.content.trim().is_empty())
            .then_some(row.content.as_str())
    }

    pub(super) fn lengths(&self) -> HashMap<DigestKey, usize> {
        self.records.iter().map(|(k, v)| (*k, v.units)).collect()
    }
    pub(super) fn read(&self, chunk: &[SourceUnit], prompt: DigestKey) -> Option<String> {
        let row = self.records.get(&start_key(&chunk[0]))?;
        (row.units == chunk.len() && row.prompt == prompt).then(|| row.content.clone())
    }
}

// Past boundaries are hints only. A changed tool group, capacity or source
// always goes through packing, exact prompt validation and the same reducer.
pub(super) fn boundaries(
    units: &[SourceUnit],
    hints: &HashMap<DigestKey, usize>,
) -> Vec<Option<usize>> {
    if hints.is_empty() {
        return Vec::new();
    }
    units
        .iter()
        .map(|u| hints.get(&start_key(u)).copied())
        .collect()
}
