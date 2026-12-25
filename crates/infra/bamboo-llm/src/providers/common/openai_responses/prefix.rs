use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

const WIRE_TRACKER_KEY_DOMAIN: &[u8] = b"bamboo/responses-wire-tracker-key/v1\0";
const WIRE_TOP_LEVEL_DOMAIN: &[u8] = b"bamboo/responses-wire-top-level/v1\0";
const WIRE_INPUT_PREFIX_DOMAIN: &[u8] = b"bamboo/responses-wire-input-prefix/v1\0";
const MAX_WIRE_TRACKER_FAMILIES: usize = 1024;

/// Relationship between two fully-lowered, override-applied, masked Responses
/// request bodies in the same privacy-preserving cache-affinity family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResponsesWirePrefixRelation {
    Baseline,
    Identical,
    ExactExtension,
    Rewrite,
    Untracked,
}

impl ResponsesWirePrefixRelation {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Baseline => "baseline",
            Self::Identical => "identical",
            Self::ExactExtension => "exact_extension",
            Self::Rewrite => "rewrite",
            Self::Untracked => "untracked",
        }
    }
}

/// Secret-free observation of the final outbound Responses shape. No prompt
/// text, tool arguments, session id, or raw cache key is retained.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResponsesWirePrefixDiagnostic {
    pub relation: ResponsesWirePrefixRelation,
    pub prefix_epoch: Option<u64>,
    pub reset_reason: Option<String>,
    pub cache_key_sha256: Option<String>,
    pub top_level_sha256: String,
    pub cumulative_item_sha256: Vec<String>,
    pub input_item_count: usize,
    pub previous_input_item_count: Option<usize>,
    pub first_divergent_item: Option<usize>,
    pub first_divergent_type: Option<String>,
}

#[derive(Debug, Clone)]
struct StoredWirePrefix {
    prefix_epoch: Option<u64>,
    top_level_sha256: String,
    cumulative_item_sha256: Vec<String>,
    item_types: Vec<String>,
}

/// Provider-instance tracker keyed by a second one-way hash of the already
/// privacy-preserving cache key. The bounded map stores hashes and structural
/// labels only.
#[derive(Clone, Default)]
pub struct ResponsesWirePrefixTracker {
    families: Arc<Mutex<HashMap<String, StoredWirePrefix>>>,
}

impl ResponsesWirePrefixTracker {
    pub fn observe_final_body(
        &self,
        body: &Value,
        prefix_epoch: Option<u64>,
        reset_reason: Option<&str>,
    ) -> ResponsesWirePrefixDiagnostic {
        let input = body
            .get("input")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or_default();
        let cumulative_item_sha256 = cumulative_input_hashes(input);
        let item_types = input.iter().map(responses_item_type).collect::<Vec<_>>();
        let top_level_sha256 = cache_affecting_top_level_sha256(body);
        let cache_key_sha256 = body
            .get("prompt_cache_key")
            .and_then(Value::as_str)
            .map(|key| domain_sha256(WIRE_TRACKER_KEY_DOMAIN, key.as_bytes()));

        let mut diagnostic = ResponsesWirePrefixDiagnostic {
            relation: ResponsesWirePrefixRelation::Untracked,
            prefix_epoch,
            reset_reason: reset_reason.map(str::to_owned),
            cache_key_sha256,
            top_level_sha256,
            cumulative_item_sha256,
            input_item_count: input.len(),
            previous_input_item_count: None,
            first_divergent_item: None,
            first_divergent_type: None,
        };
        let Some(family) = diagnostic.cache_key_sha256.clone() else {
            return diagnostic;
        };
        let mut families = self
            .families
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if families.len() >= MAX_WIRE_TRACKER_FAMILIES && !families.contains_key(&family) {
            if let Some(evict) = families.keys().next().cloned() {
                families.remove(&evict);
            }
        }
        let current = StoredWirePrefix {
            prefix_epoch,
            top_level_sha256: diagnostic.top_level_sha256.clone(),
            cumulative_item_sha256: diagnostic.cumulative_item_sha256.clone(),
            item_types,
        };
        if let Some(previous) = families.get(&family) {
            diagnostic.previous_input_item_count = Some(previous.cumulative_item_sha256.len());
            (
                diagnostic.relation,
                diagnostic.first_divergent_item,
                diagnostic.first_divergent_type,
            ) = classify_wire_prefix(previous, &current);
        } else {
            diagnostic.relation = ResponsesWirePrefixRelation::Baseline;
        }
        families.insert(family, current);
        diagnostic
    }
}

fn classify_wire_prefix(
    previous: &StoredWirePrefix,
    current: &StoredWirePrefix,
) -> (ResponsesWirePrefixRelation, Option<usize>, Option<String>) {
    if previous.prefix_epoch != current.prefix_epoch
        || previous.top_level_sha256 != current.top_level_sha256
    {
        return (
            ResponsesWirePrefixRelation::Rewrite,
            None,
            Some("top_level_or_epoch".to_string()),
        );
    }
    if let Some(index) = previous
        .cumulative_item_sha256
        .iter()
        .zip(&current.cumulative_item_sha256)
        .position(|(a, b)| a != b)
    {
        return (
            ResponsesWirePrefixRelation::Rewrite,
            Some(index),
            current
                .item_types
                .get(index)
                .cloned()
                .or_else(|| previous.item_types.get(index).cloned()),
        );
    }
    if current.cumulative_item_sha256.len() < previous.cumulative_item_sha256.len() {
        let index = current.cumulative_item_sha256.len();
        return (
            ResponsesWirePrefixRelation::Rewrite,
            Some(index),
            previous.item_types.get(index).cloned(),
        );
    }
    if current.cumulative_item_sha256.len() == previous.cumulative_item_sha256.len() {
        (ResponsesWirePrefixRelation::Identical, None, None)
    } else {
        (ResponsesWirePrefixRelation::ExactExtension, None, None)
    }
}

fn cumulative_input_hashes(input: &[Value]) -> Vec<String> {
    let mut hasher = Sha256::new();
    hasher.update(WIRE_INPUT_PREFIX_DOMAIN);
    input
        .iter()
        .map(|item| {
            let bytes = serde_json::to_vec(item).expect("Responses input item is serializable");
            hasher.update((bytes.len() as u64).to_be_bytes());
            hasher.update(bytes);
            hex::encode(hasher.clone().finalize())
        })
        .collect()
}

fn cache_affecting_top_level_sha256(body: &Value) -> String {
    let top_level = body.as_object().map_or_else(
        || body.clone(),
        |object| {
            Value::Object(
                object
                    .iter()
                    .filter(|(key, _)| key.as_str() != "input")
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
            )
        },
    );
    let bytes = serde_json::to_vec(&top_level).expect("Responses body is serializable");
    domain_sha256(WIRE_TOP_LEVEL_DOMAIN, &bytes)
}

fn responses_item_type(item: &Value) -> String {
    let item_type = item
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    if item_type == "message" {
        let role = item
            .get("role")
            .and_then(Value::as_str)
            .filter(|role| {
                matches!(
                    *role,
                    "user" | "assistant" | "system" | "developer" | "tool"
                )
            })
            .unwrap_or("unknown");
        return format!("message:{role}");
    }

    // Raw-input compatibility callers can author arbitrary JSON. Log only a
    // closed set of protocol structural labels so an attacker cannot smuggle
    // prompt text or credentials into `first_divergent_type`.
    match item_type {
        "function_call"
        | "function_call_output"
        | "computer_call"
        | "computer_call_output"
        | "reasoning"
        | "item_reference"
        | "custom_tool_call"
        | "custom_tool_call_output"
        | "web_search_call"
        | "file_search_call"
        | "code_interpreter_call"
        | "local_shell_call"
        | "local_shell_call_output"
        | "apply_patch_call"
        | "apply_patch_call_output"
        | "mcp_call"
        | "mcp_approval_request"
        | "mcp_approval_response" => item_type.to_string(),
        _ => "unknown".to_string(),
    }
}

fn domain_sha256(domain: &[u8], bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(domain);
    hasher.update((bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}
