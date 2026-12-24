use crate::provider::{LLMError, Result};
use crate::providers::common::tool_schema::sanitize_anthropic_tool_input_schema;
use bamboo_domain::{
    resolve_tool_reference_name, CapabilityLoadingClass, CapabilityLoadingMode,
    ClassifiedToolIdentity, ProviderFamily, ProviderProtocol, ProviderTranscriptGroup,
    ProviderTranscriptItem, ProviderTranscriptItemKind, ToolSchema,
};
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashMap};

pub(super) const ANTHROPIC_TOOL_SEARCH_TYPE: &str = "tool_search_tool_regex_20251119";
pub(super) const ANTHROPIC_TOOL_SEARCH_NAME: &str = "tool_search_tool_regex";
const ANTHROPIC_TOOL_SEARCH_MODEL_PREFIXES: [&str; 10] = [
    "claude-fable-5",
    "claude-mythos-5",
    "claude-opus-5",
    "claude-opus-4-8",
    "claude-opus-4-7",
    "claude-opus-4-6",
    "claude-opus-4-5",
    "claude-sonnet-4-6",
    "claude-sonnet-4-5",
    "claude-haiku-4-5",
];

pub(super) fn supports_anthropic_tool_search(model: &str) -> bool {
    let model = model.trim();
    ANTHROPIC_TOOL_SEARCH_MODEL_PREFIXES.iter().any(|prefix| {
        model == *prefix
            || model.strip_prefix(prefix).is_some_and(|suffix| {
                suffix.len() == 9
                    && suffix.starts_with('-')
                    && suffix[1..].bytes().all(|byte| byte.is_ascii_digit())
            })
    })
}

pub(crate) fn apply_required_tool_choice(body: &mut Value, required_tool: Option<&str>) {
    if let Some(name) = required_tool {
        body["tool_choice"] = json!({
            "type": "tool",
            "name": name,
            "disable_parallel_tool_use": true
        });
    }
}

fn tool_to_anthropic_json(tool: &ToolSchema) -> Value {
    json!({
        "name": tool.function.name,
        "description": tool.function.description,
        "input_schema": sanitize_anthropic_tool_input_schema(&tool.function.parameters),
    })
}

pub(crate) fn tools_to_anthropic_json(
    tools: &[ToolSchema],
    capability_loading_mode: CapabilityLoadingMode,
) -> Vec<Value> {
    if capability_loading_mode != CapabilityLoadingMode::Progressive {
        return tools.iter().map(tool_to_anthropic_json).collect();
    }

    let mut rendered = tools
        .iter()
        .filter_map(|tool| {
            let identity = ClassifiedToolIdentity::from_schema_name(&tool.function.name)?;
            if identity.loading_class() == CapabilityLoadingClass::HostOnly {
                return None;
            }
            let mut value = tool_to_anthropic_json(tool);
            if identity.loading_class() == CapabilityLoadingClass::Deferred {
                value["defer_loading"] = Value::Bool(true);
            }
            Some(value)
        })
        .collect::<Vec<_>>();

    rendered.push(json!({
        "type": ANTHROPIC_TOOL_SEARCH_TYPE,
        "name": ANTHROPIC_TOOL_SEARCH_NAME,
    }));
    rendered
}

pub(super) fn anthropic_reference_names(
    item: &ProviderTranscriptItem,
) -> impl Iterator<Item = &str> {
    let references = match item.kind() {
        ProviderTranscriptItemKind::AnthropicToolSearchToolResult => {
            item.payload().pointer("/content/tool_references")
        }
        ProviderTranscriptItemKind::AnthropicToolResult => item.payload().get("content"),
        _ => None,
    };
    references
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|reference| reference.get("tool_name").and_then(Value::as_str))
}

pub(super) fn eligible_tools_by_name(
    tools: &[ToolSchema],
) -> impl Iterator<Item = (String, &ToolSchema)> {
    tools.iter().filter_map(|tool| {
        let identity = ClassifiedToolIdentity::from_schema_name(&tool.function.name)?;
        (identity.loading_class() != CapabilityLoadingClass::HostOnly)
            .then(|| (identity.execution_name().to_owned(), tool))
    })
}

fn validated_references<'a>(
    groups: impl IntoIterator<Item = &'a ProviderTranscriptGroup>,
) -> impl Iterator<Item = &'a str> {
    groups
        .into_iter()
        .filter(|group| {
            group.family() == ProviderFamily::Anthropic
                && group.protocol() == ProviderProtocol::AnthropicMessages2023_06_01
                && ProviderTranscriptGroup::validate_items(group.items()).is_ok()
        })
        .flat_map(|group| group.items().iter())
        .flat_map(anthropic_reference_names)
}

/// Extract provider-loaded tool identities from already typed Anthropic history.
///
/// Only references that name an exact definition in this request's eligible
/// catalog are returned. This keeps the top-level `tools` array authoritative:
/// an unknown, removed, disabled, HostOnly, or alias-only reference cannot make
/// a function callable or produce an upstream missing-definition error.
pub fn validated_anthropic_loaded_tool_names<'a>(
    groups: impl IntoIterator<Item = &'a ProviderTranscriptGroup>,
    eligible_tools: &[ToolSchema],
) -> Vec<String> {
    let catalog: BTreeSet<_> = eligible_tools_by_name(eligible_tools)
        .map(|(name, _)| name)
        .collect();
    validated_references(groups)
        .filter_map(|reference| {
            resolve_tool_reference_name(reference, |name| catalog.contains(name))
                .filter(|name| name == reference)
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// Resolve every model-visible Anthropic reference occurrence, in transcript
/// order, to the exact complete definition from this request's frozen catalog.
/// Repeated references remain repeated because each one is expanded at a
/// distinct history position by the provider.
pub(super) fn validated_anthropic_reference_definitions_in_order<'a>(
    groups: impl IntoIterator<Item = &'a ProviderTranscriptGroup>,
    eligible_tools: &[ToolSchema],
) -> Result<Vec<Value>> {
    let catalog: HashMap<_, _> = eligible_tools_by_name(eligible_tools).collect();
    validated_references(groups)
        .map(|reference| {
            let tool = catalog.get(reference).ok_or_else(|| {
                LLMError::Api(format!(
            "Anthropic tool reference '{reference}' was not offered in the eligible catalog"
        ))
            })?;
            Ok(tool_to_anthropic_json(tool))
        })
        .collect()
}
