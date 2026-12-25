use crate::types::LLMChunk;
use bamboo_domain::{FunctionCall, ToolCall};
use serde_json::Value;
use std::collections::{HashMap, HashSet};

#[derive(Default)]
pub(super) struct Calls {
    pending: HashMap<String, PendingCall>,
    // A completed response can repeat a call with only one identity preserved.
    emitted_items: HashSet<String>,
    emitted_calls: HashSet<String>,
    emitted_outputs: HashSet<i64>,
}

#[derive(Default)]
struct PendingCall {
    call_id: Option<String>,
    name: Option<String>,
    arguments: String,
    seeded_from_snapshot: bool,
}

impl Calls {
    pub(super) fn delta(&mut self, event: &Value) {
        let id = event["item_id"].as_str().unwrap_or_default();
        let delta = event["delta"].as_str().unwrap_or_default();
        if id.is_empty() || delta.is_empty() {
            return;
        }
        let entry = self.pending.entry(id.to_owned()).or_default();
        // The first delta restarts a complete JSON object but continues a
        // partial prefix. Later deltas always append, even after valid JSON.
        if std::mem::take(&mut entry.seeded_from_snapshot)
            && serde_json::from_str::<Value>(&entry.arguments).is_ok_and(|v| v.is_object())
        {
            entry.arguments.clear();
        }
        entry.arguments.push_str(delta);
    }

    pub(super) fn added(&mut self, event: &Value, wire: super::Wire) {
        let item = &event["item"];
        if item["type"] != "function_call" {
            return;
        }
        let Some(id) = item["id"]
            .as_str()
            .or_else(|| event["item_id"].as_str())
            .filter(|s| !s.is_empty())
        else {
            return;
        };
        let entry = self.pending.entry(id.to_owned()).or_default();
        entry.apply(item, wire, false);
    }

    pub(super) fn finish(
        &mut self,
        key: String,
        output_index: Option<i64>,
        snapshot: Option<(&Value, super::Wire)>,
    ) -> Option<LLMChunk> {
        let entry = if let Some((item, wire)) = snapshot {
            let call_id = item
                .get("call_id")
                .or_else(|| item.get("id"))
                .and_then(Value::as_str);
            if self.emitted_items.contains(&key)
                || call_id.is_some_and(|id| self.emitted_calls.contains(id))
                || output_index.is_some_and(|index| self.emitted_outputs.contains(&index))
            {
                return None;
            }
            let mut entry = self.pending.remove(&key).unwrap_or_default();
            entry.apply(item, wire, true);
            entry
        } else {
            self.pending.remove(&key)?
        };
        let call = ToolCall {
            id: entry.call_id?,
            tool_type: "function".to_owned(),
            function: FunctionCall {
                name: entry.name?,
                arguments: entry.arguments,
            },
        };
        self.emitted_items.insert(key);
        if !call.id.is_empty() {
            self.emitted_calls.insert(call.id.clone());
        }
        self.emitted_outputs.extend(output_index);
        Some(LLMChunk::ToolCalls(vec![call]))
    }

    pub(super) fn completed(
        &mut self,
        item: &Value,
        hint: Option<&str>,
        index: Option<i64>,
        wire: super::Wire,
    ) -> Option<LLMChunk> {
        // A sparse done frame may carry a new call_id. Prefer an identity
        // already holding the name or arguments from earlier frames.
        let mut ids = [item["id"].as_str(), hint, item["call_id"].as_str()]
            .into_iter()
            .flatten()
            .filter(|id| !id.is_empty());
        let key = ids
            .clone()
            .find(|id| self.pending.contains_key(*id))
            .or_else(|| ids.next())
            .map(str::to_owned)
            .or_else(|| index.map(|index| format!("output:{index}")))?;
        self.finish(key, index, Some((item, wire)))
    }
}

impl PendingCall {
    fn apply(&mut self, item: &Value, wire: super::Wire, done: bool) {
        let (call_id, name, arguments) = wire.function_call_fields(item);
        self.call_id = self.call_id.take().or(call_id);
        self.name = self.name.take().or(name);
        if let Some(args) =
            arguments.filter(|args| !args.is_empty() && (done || self.arguments.is_empty()))
        {
            self.arguments = args;
            self.seeded_from_snapshot = !done;
        }
    }
}

impl super::Wire {
    fn function_call_fields(
        &self,
        item: &Value,
    ) -> (Option<String>, Option<String>, Option<String>) {
        #[cfg(feature = "litellm-wire-types")]
        if matches!(self, Self::LiteLlm) {
            use bamboo_litellm_llms_types::formats::responses::ResponsesFunctionCall;
            use serde::Deserialize;
            if let Ok(call) = ResponsesFunctionCall::deserialize(item) {
                // A gateway can overload id when the call_id key is absent.
                let id = if item.get("call_id").is_some() {
                    call.call_id
                } else {
                    call.id
                };
                return (id, call.name, call.arguments);
            }
        }
        (
            item.get("call_id")
                .or_else(|| item.get("id"))
                .and_then(Value::as_str)
                .map(str::to_owned),
            item.get("name").and_then(Value::as_str).map(str::to_owned),
            item.get("arguments")
                .and_then(Value::as_str)
                .map(str::to_owned),
        )
    }
}
