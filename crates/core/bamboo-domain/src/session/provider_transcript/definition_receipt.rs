//! Local disclosure evidence, kept outside the provider payload.
use super::*;
use crate::ToolSchema;
use serde_json::json;

const RECEIPT_DOMAIN: &[u8] = b"bamboo/openai-client-disclosure/v1\0";

fn receipt(schema: &ToolSchema, wire: &Value) -> String {
    hash_json(RECEIPT_DOMAIN, &json!({"host":schema, "wire":wire}))
}

impl ProviderTranscriptItem {
    /// Lower the selected entries once, while both the original constraints and
    /// the exact Responses projection are available.
    pub fn try_from_openai_client_search(
        call_id: &str,
        selected: &[ToolSchema],
        lower: fn(&ToolSchema) -> Value,
    ) -> Result<Self, ProviderTranscriptError> {
        let mut tools = Vec::with_capacity(selected.len());
        let mut receipts = Vec::with_capacity(selected.len());
        for schema in selected {
            let wire = lower(schema);
            if wire["type"] != schema.schema_type
                || wire["name"] != schema.function.name
                || wire["description"] != schema.function.description
            {
                return Err(ProviderTranscriptError::InvalidItem(
                    "mismatched client projection",
                ));
            }
            receipts.push(receipt(schema, &wire));
            tools.push(wire);
        }
        Self::try_from_parts(
            ProviderFamily::OpenAi,
            ProviderProtocol::OpenAiResponsesV1,
            ProviderTranscriptOrigin::HostToolSearch,
            ProviderTranscriptAuthor::ToolResult,
            json!({
                "type":"tool_search_output", "execution":"client",
                "status":"completed", "call_id":call_id, "tools":tools
            }),
            Some(receipts),
        )
    }
}

// Protocol validation already established status, author and execution. The
// receipt format is narrower than the historical Responses replay grammar.
pub(super) fn validate(
    family: ProviderFamily,
    origin: ProviderTranscriptOrigin,
    kind: ProviderTranscriptItemKind,
    payload: &Value,
    receipts: &[String],
) -> Result<(), ProviderTranscriptError> {
    let invalid = || ProviderTranscriptError::InvalidItem("client definition receipts");
    if family != ProviderFamily::OpenAi
        || origin != ProviderTranscriptOrigin::HostToolSearch
        || kind != ProviderTranscriptItemKind::OpenAiToolSearchOutput
    {
        return Err(invalid());
    }
    let tools = payload["tools"].as_array().ok_or_else(invalid)?;
    let mut names = HashSet::new();
    if tools.len() != receipts.len() {
        return Err(invalid());
    }
    for (tool, digest) in tools.iter().zip(receipts) {
        if !is_sha256_hex(digest)
            || tool.as_object().is_none_or(|fields| fields.len() != 6)
            || tool["type"] != "function"
            || !names.insert(tool["name"].as_str().ok_or_else(invalid)?)
            || !tool["description"].is_string()
            || !tool["parameters"].is_object()
            || tool["strict"] != false
            || tool["defer_loading"] != true
        {
            return Err(invalid());
        }
    }
    Ok(())
}

/// Intersect the most recent disclosure per exact execution name with the
/// current eligible catalog. Callers supply the active route's replayable groups
/// in transcript order. An older definition cannot override a later refresh.
pub fn current_openai_client_tool_names<'a>(
    groups: impl IntoIterator<Item = &'a ProviderTranscriptGroup>,
    eligible: &[ToolSchema],
    lower: fn(&ToolSchema) -> Value,
) -> Vec<String> {
    let mut latest = HashMap::new();
    for group in groups {
        if group.family() != ProviderFamily::OpenAi
            || group.protocol() != ProviderProtocol::OpenAiResponsesV1
            || ProviderTranscriptGroup::validate_items(group.items()).is_err()
        {
            continue;
        }
        for item in group.items() {
            if item.kind != ProviderTranscriptItemKind::OpenAiToolSearchOutput {
                continue;
            }
            let Some(receipts) = &item.definition_receipts else {
                for name in openai_loaded_tool_names(item.payload()) {
                    latest.remove(&name);
                }
                continue;
            };
            for (tool, digest) in item.payload["tools"]
                .as_array()
                .into_iter()
                .flatten()
                .zip(receipts)
            {
                if let Some(name) = tool["name"].as_str() {
                    latest.insert(name.to_owned(), (tool, digest));
                }
            }
        }
    }
    eligible
        .iter()
        .filter_map(|schema| {
            let name = &schema.function.name;
            let &(wire, digest) = latest.get(name)?;
            (wire == &lower(schema) && digest == &receipt(schema, wire)).then(|| name.clone())
        })
        .collect()
}
