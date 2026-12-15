//! Short-lived, process-local map results. A hit never skips final reduction,
//! provider projection or the session checkpoint.
use super::{LlmSummarizer, SummaryRequestBudget};
use bamboo_domain::{Message, Session};
use bamboo_llm::{
    provider::{queued_identity_for, QueuedRouteIdentity},
    LLMProvider,
};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

const MAX_BYTES: usize = 8 * 1024 * 1024;
const MAX_PARTS: usize = 128;
const MAX_AGE: Duration = Duration::from_secs(600);

#[derive(Default, Clone)]
pub(crate) struct PartCache(Arc<Mutex<VecDeque<Entry>>>);

struct Entry {
    source: [u8; 32],
    prompt: [u8; 32],
    provider: Weak<dyn LLMProvider>,
    saved: Instant,
    content: Arc<str>,
}

pub(super) struct Retry {
    cache: PartCache,
    pinned: HashMap<[u8; 32], Arc<str>>,
    provider: Weak<dyn LLMProvider>,
    source: [u8; 32],
}

impl Retry {
    pub(super) fn new(
        cache: PartCache,
        session: &Session,
        summarizer: &LlmSummarizer,
        budget: &SummaryRequestBudget,
        messages: &[Message],
    ) -> Option<Self> {
        let QueuedRouteIdentity::Stable(provider) = queued_identity_for(&summarizer.llm) else {
            return None;
        };
        let mut hash = Sha256::new();
        // Message-summary rows have freshly allocated timestamps. Hash what
        // is actually sent to the mapper, including provenance, IDs and roles.
        hash.update(
            serde_json::to_vec(&(
                &session.id,
                session.created_at,
                session.conversation_revision(),
                summarizer
                    .segments
                    .as_ref()
                    .map(|history| history.identity()),
                &session.authority_identity,
                session.root_tool_authority_revision,
                &summarizer.model,
                summarizer
                    .llm
                    .default_compression_reasoning_effort(&summarizer.model),
                &summarizer.existing_summary,
                &summarizer.custom_instructions,
                summarizer.render_shared_context(),
                format!("{:?}", summarizer.summary_mode),
                format!("{budget:?}"),
            ))
            .ok()?,
        );
        for message in messages {
            let content = LlmSummarizer::render_messages(std::slice::from_ref(message));
            hash.update((content.len() as u64).to_be_bytes());
            hash.update(content.as_bytes());
        }
        Some(Self {
            cache,
            pinned: HashMap::new(),
            provider: Arc::downgrade(&provider),
            source: hash.finalize().into(),
        })
    }

    fn matching(&self, entry: &Entry) -> bool {
        entry.source == self.source && self.provider.ptr_eq(&entry.provider)
    }

    pub(super) fn prompt_key(prompt: &[Message]) -> [u8; 32] {
        let mut hash = Sha256::new();
        for row in prompt {
            hash.update(format!("{:?}", row.role).as_bytes());
            hash.update((row.content.len() as u64).to_be_bytes());
            hash.update(row.content.as_bytes());
        }
        hash.finalize().into()
    }

    pub(super) fn completed_maps(&self) -> HashSet<[u8; 32]> {
        self.cache
            .0
            .lock()
            .iter()
            .filter(|entry| self.matching(entry) && entry.saved.elapsed() < MAX_AGE)
            .map(|entry| entry.prompt)
            .collect()
    }

    // Acquire live results atomically before queueing. Concurrent eviction
    // can remove entries from the shared cache but not from this one pass.
    pub(super) fn pin(&mut self, prompts: &HashSet<[u8; 32]>) -> bool {
        let entries = self.cache.0.lock();
        let pinned: HashMap<_, _> = entries
            .iter()
            .filter(|entry| {
                self.matching(entry)
                    && entry.saved.elapsed() < MAX_AGE
                    && prompts.contains(&entry.prompt)
            })
            .map(|entry| (entry.prompt, entry.content.clone()))
            .collect();
        if pinned.len() != prompts.len() {
            return false;
        }
        self.pinned = pinned;
        true
    }

    pub(super) fn pins_match(&self, keys: impl Iterator<Item = [u8; 32]>) -> bool {
        if self.pinned.is_empty() {
            return true;
        }
        let mut missing: HashSet<_> = self.pinned.keys().copied().collect();
        for key in keys {
            missing.remove(&key);
            if missing.is_empty() {
                return true;
            }
        }
        false
    }

    pub(super) fn read(&self, prompt: [u8; 32]) -> Option<String> {
        if let Some(content) = self.pinned.get(&prompt) {
            return Some(content.to_string());
        }
        let mut entries = self.cache.0.lock();
        entries.retain(|e| e.saved.elapsed() < MAX_AGE && e.provider.strong_count() > 0);
        entries
            .iter()
            .find(|e| e.prompt == prompt && self.matching(e))
            .map(|e| e.content.to_string())
    }

    pub(super) fn store(&self, prompt: [u8; 32], content: &str) {
        if content.len() > MAX_BYTES || content.trim().is_empty() {
            return;
        }
        let mut entries = self.cache.0.lock();
        entries.retain(|e| e.prompt != prompt || !self.matching(e));
        let mut bytes: usize = entries.iter().map(|e| e.content.len()).sum();
        while entries.len() >= MAX_PARTS || bytes + content.len() > MAX_BYTES {
            let Some(first) = entries.pop_front() else {
                break;
            };
            bytes -= first.content.len();
        }
        entries.push_back(Entry {
            source: self.source,
            prompt,
            provider: self.provider.clone(),
            saved: Instant::now(),
            content: Arc::from(content),
        });
    }

    pub(super) fn clear(&self) {
        self.cache.0.lock().retain(|e| !self.matching(e));
    }
}
