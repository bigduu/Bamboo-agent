use crate::types::LLMChunk;
use serde_json::Value;
use std::collections::{HashMap, HashSet};

#[derive(Default)]
pub(super) struct Answer {
    outputs: HashMap<i64, SeenOutput>,
    items: HashSet<String>,
    unkeyed_delta: bool,
}

enum SeenOutput {
    MessageSnapshot,
    IndexedParts(HashSet<i64>),
    AllParts,
}

impl SeenOutput {
    fn accept_part(&mut self, index: Option<i64>, done: bool) -> bool {
        match (self, index) {
            (Self::AllParts, _) => !done,
            (Self::IndexedParts(parts), Some(index)) => parts.insert(index) || !done,
            (Self::IndexedParts(_), None) if done => false,
            (slot, None) => {
                *slot = Self::AllParts;
                true
            }
            (slot @ Self::MessageSnapshot, Some(index)) => {
                *slot = Self::IndexedParts(HashSet::from([index]));
                true
            }
        }
    }
}

impl Answer {
    pub(super) fn part(&mut self, event: &Value, part: &Value, done: bool) -> Option<LLMChunk> {
        // Added parts can include a snapshot that overlaps future deltas.
        let delta = part.get("delta").and_then(Value::as_str);
        let text = if done {
            part.get("text").and_then(Value::as_str).or(delta)
        } else {
            delta
        }?;
        if text.is_empty() {
            return None;
        }
        if let Some(output) = event.get("output_index").and_then(Value::as_i64) {
            let index = event
                .get("content_index")
                .and_then(Value::as_i64)
                .or_else(|| event.pointer("/part/index").and_then(Value::as_i64));
            let seen = self
                .outputs
                .entry(output)
                .or_insert(SeenOutput::MessageSnapshot);
            if !seen.accept_part(index, done) {
                return None;
            }
        } else if !self.accept_item(super::item_id(event), done) {
            return None;
        }
        Some(LLMChunk::Token(text.to_owned()))
    }

    fn accept_item(&mut self, id: Option<&str>, done: bool) -> bool {
        match id {
            Some(id) => self.items.insert(id.to_owned()) || !done,
            None if done => !self.unkeyed_delta,
            None => {
                self.unkeyed_delta = true;
                true
            }
        }
    }

    pub(super) fn message(
        &mut self,
        item: &Value,
        id: Option<&str>,
        index: Option<i64>,
    ) -> Option<LLMChunk> {
        if index.is_some_and(|i| self.outputs.contains_key(&i)) {
            return None;
        }
        let text: String = item
            .get("content")?
            .as_array()?
            .iter()
            .filter(|part| part["type"] == "output_text")
            .filter_map(|part| part.get("text").and_then(Value::as_str))
            .collect();
        if text.is_empty() || !self.accept_item(id, true) {
            return None;
        }
        if let Some(index) = index {
            self.outputs.insert(index, SeenOutput::MessageSnapshot);
        }
        Some(LLMChunk::Token(text))
    }
}
