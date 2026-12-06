use std::collections::{hash_map::DefaultHasher, HashMap};
use std::hash::{Hash, Hasher};
use std::sync::LazyLock;

use bamboo_domain::bounded_dedup::{BoundedFingerprintSet, DEFAULT_BOUNDED_FINGERPRINT_CAPACITY};
use serde_json::{error::Category, json, Value};

const DETAIL_LIMIT: usize = DEFAULT_BOUNDED_FINGERPRINT_CAPACITY;
static REPORTED_BLOCKS: LazyLock<BoundedFingerprintSet> =
    LazyLock::new(|| BoundedFingerprintSet::new(DETAIL_LIMIT));
static REPORTED_BATCHES: LazyLock<BoundedFingerprintSet> =
    LazyLock::new(|| BoundedFingerprintSet::new(DETAIL_LIMIT));

struct Fallback {
    block: u64,
    args_len: usize,
    error: Option<Category>,
}

#[derive(Default)]
pub(super) struct ToolInputWarnings {
    total: usize,
    batch: DefaultHasher,
    details: Vec<Fallback>,
}

impl ToolInputWarnings {
    /// Messages requires an object. Empty arguments mean a zero-argument call.
    /// Preserve other non-object inputs in the existing compatibility envelope.
    pub(super) fn input(
        &mut self,
        owner_id: &str,
        call_id: &str,
        tool_name: &str,
        arguments: &str,
    ) -> Value {
        let trimmed = arguments.trim();
        if trimmed.is_empty() {
            return json!({});
        }
        let error = match serde_json::from_str::<Value>(trimmed) {
            Ok(value) if value.is_object() => return value,
            Ok(_) => None,
            Err(error) => Some(error.classify()),
        };

        let mut identity = DefaultHasher::new();
        // Compatibility requests can omit message IDs or reuse a call ID. A
        // changed malformed input merits a new diagnostic. Retain only its hash.
        (owner_id, call_id, tool_name, trimmed).hash(&mut identity);
        let block = identity.finish();
        block.hash(&mut self.batch);
        self.total += 1;
        if self.total <= DETAIL_LIMIT {
            self.details.push(Fallback {
                block,
                args_len: trimmed.len(),
                error,
            });
        }
        json!({ "_raw": arguments })
    }

    pub(super) fn report(self) {
        if self.total == 0 || !REPORTED_BATCHES.insert_if_new(&self.total, &self.batch.finish()) {
            return;
        }
        // A batch larger than the block cache would evict its own entries on
        // every replay. Give it one summary keyed by the whole ordered batch.
        if self.total > DETAIL_LIMIT {
            tracing::warn!(
                fallback_blocks = self.total,
                "Anthropic tool_use input fallback to _raw object for a large batch"
            );
            return;
        }
        // Compatibility callers can supply identical blocks without unique IDs.
        // Count occurrences of that fingerprint, so unrelated insertions do not
        // change the identity of an existing block.
        let mut occurrences = HashMap::<u64, usize>::new();
        for fallback in self.details {
            let occurrence = occurrences.entry(fallback.block).or_default();
            let first = REPORTED_BLOCKS.insert_if_new(&fallback.block, occurrence);
            *occurrence += 1;
            if !first {
                continue;
            }
            match fallback.error {
                Some(error) => tracing::warn!(
                    "Anthropic tool_use input fallback to _raw object: invalid JSON arguments, args_len={}, error_kind={:?}",
                    fallback.args_len, error
                ),
                None => tracing::warn!(
                    "Anthropic tool_use input fallback to _raw object: arguments are valid JSON but not an object, args_len={}",
                    fallback.args_len
                ),
            }
        }
    }
}
