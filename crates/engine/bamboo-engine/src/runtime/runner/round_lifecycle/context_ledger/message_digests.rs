//! Short-lived reuse across budget projections, dispatch and tool continuations.
//! IDs can survive edits. Check provider-visible fields before reusing a digest.
use std::sync::{Arc, OnceLock};

use bamboo_agent_core::{Message, Role};
use bamboo_domain::{MessagePart, MessagePhase, ToolCall};
use quick_cache::{sync::Cache, Weighter};

use super::{model_message_preimage, sha256_hex};

const BUDGET: usize = 2 * 1024 * 1024;

struct Entry {
    role: Role,
    content: String,
    reasoning: Option<String>,
    reasoning_signature: Option<String>,
    content_parts: Option<Vec<MessagePart>>,
    phase: Option<MessagePhase>,
    tool_calls: Option<Vec<ToolCall>>,
    tool_call_id: Option<String>,
    tool_success: Option<bool>,
    digest: String,
    anchor: OnceLock<String>,
    weight: u64,
}

impl Entry {
    fn matches(&self, m: &Message) -> bool {
        self.role == m.role
            && self.content == m.content
            && self.reasoning == m.reasoning
            && self.reasoning_signature == m.reasoning_signature
            && self.content_parts == m.content_parts
            && self.phase == m.phase
            && self.tool_calls == m.tool_calls
            && self.tool_call_id == m.tool_call_id
            && self.tool_success == m.tool_success
    }

    fn new(m: &Message, digest: String, weight: usize) -> Self {
        Self {
            role: m.role.clone(),
            content: m.content.clone(),
            reasoning: m.reasoning.clone(),
            reasoning_signature: m.reasoning_signature.clone(),
            content_parts: m.content_parts.clone(),
            phase: m.phase.clone(),
            tool_calls: m.tool_calls.clone(),
            tool_call_id: m.tool_call_id.clone(),
            tool_success: m.tool_success,
            digest,
            anchor: OnceLock::new(),
            weight: weight as u64,
        }
    }
}

#[derive(Clone, Copy)]
struct Weight;
impl Weighter<usize, Arc<Entry>> for Weight {
    fn weight(&self, _: &usize, value: &Arc<Entry>) -> u64 {
        value.weight
    }
}

#[derive(Default)]
pub(crate) struct MessageDigests(OnceLock<Cache<usize, Arc<Entry>, Weight>>);

impl MessageDigests {
    pub(super) fn anchor(&self, index: usize, digest: &str) -> String {
        if let Some(entry) = self
            .0
            .get()
            .and_then(|cache| cache.get(&index))
            .filter(|entry| entry.digest == digest)
        {
            return entry
                .anchor
                .get_or_init(|| super::deterministic_anchor(index, digest))
                .clone();
        }
        super::deterministic_anchor(index, digest)
    }

    pub(super) fn transcript(&self, messages: &[Message]) -> Vec<String> {
        let started = std::time::Instant::now();
        let cache = self
            .0
            .get_or_init(|| Cache::with_weighter(128, BUDGET as u64, Weight));
        let mut hits = 0usize;
        let digests = messages
            .iter()
            .enumerate()
            .map(|(index, message)| {
                if let Some(entry) = cache.get(&index).filter(|entry| entry.matches(message)) {
                    hits += 1;
                    return entry.digest.clone();
                }
                let bytes = model_message_preimage(message);
                let digest = sha256_hex(&bytes);
                let weight = std::mem::size_of::<Entry>()
                    + digest.len() + 71 // optional "anchor_" plus hex SHA-256
                    + bytes.len()
                    + message
                        .content_parts
                        .as_ref()
                        .map_or(0, |parts| std::mem::size_of_val(parts.as_slice()))
                    + message
                        .tool_calls
                        .as_ref()
                        .map_or(0, |calls| std::mem::size_of_val(calls.as_slice()));
                if weight <= BUDGET / 8 {
                    cache.insert(index, Arc::new(Entry::new(message, digest.clone(), weight)));
                }
                digest
            })
            .collect();
        tracing::debug!(target: "bamboo.request_preparation", phase = "message_hashes",
            messages = messages.len(), reused = hits, computed = messages.len() - hits,
            digest_ns = started.elapsed().as_nanos() as u64,
            "reconciled model-visible message digests");
        digests
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::{FunctionCall, MessagePart, MessagePhase};

    #[test]
    fn append_reuses_exact_provider_fields_and_same_id_edits_recompute() {
        let cache = MessageDigests::default();
        let mut m = Message::user("original");
        let first = cache.transcript(&[m.clone()]);
        let entry = cache.0.get().unwrap().get(&0).unwrap();
        m.id = "different-id".into();
        m.metadata = Some(serde_json::json!({"unrelated":1}));
        m.compressed = true;
        assert_eq!(
            cache.transcript(&[m.clone(), Message::user("new")])[0],
            first[0]
        );
        assert!(Arc::ptr_eq(
            &entry,
            &cache.0.get().unwrap().get(&0).unwrap()
        ));
        let edits: &[fn(&mut Message)] = &[
            |m| m.role = Role::Assistant,
            |m| m.content = "revision".into(),
            |m| m.reasoning = Some("thought".into()),
            |m| m.reasoning_signature = Some("signed".into()),
            |m| {
                m.content_parts = Some(vec![MessagePart::Text {
                    text: "part".into(),
                }])
            },
            |m| m.phase = Some(MessagePhase::Commentary),
            |m| {
                m.tool_calls = Some(vec![ToolCall {
                    id: "call".into(),
                    tool_type: "function".into(),
                    function: FunctionCall {
                        name: "Read".into(),
                        arguments: "{}".into(),
                    },
                }])
            },
            |m| m.tool_call_id = Some("result".into()),
            |m| m.tool_success = Some(false),
        ];
        for edit in edits {
            let mut changed = m.clone();
            edit(&mut changed);
            let actual = cache.transcript(std::slice::from_ref(&changed));
            assert_eq!(actual[0], sha256_hex(&model_message_preimage(&changed)));
            assert_ne!(actual, first);
            assert_eq!(cache.transcript(std::slice::from_ref(&m)), first);
        }
        assert_eq!(cache.transcript(&[]), Vec::<String>::new());
    }
}
