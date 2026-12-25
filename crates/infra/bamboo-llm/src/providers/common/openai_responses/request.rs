use super::input::render_input;
use super::tools::{
    tools_to_progressive_responses_json, tools_to_responses_json, ResponsesToolSearchExecution,
};
use crate::cache::PromptCachePlan;
use crate::provider::ResponsesRequestOptions;
use bamboo_domain::{
    CapabilityLoadingMode, Message, ProviderFamily, ProviderProtocol, ReasoningEffort, Role,
    ToolSchema,
};
use serde_json::{json, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResponsesInputSource {
    Explicit,
    Generic,
}

#[derive(Debug, Clone, Copy)]
pub struct ResponsesInputSelection<'a> {
    pub input_messages: &'a [Message],
    pub source: ResponsesInputSource,
    pub fallback_removed_duplicate_system: bool,
    pub original_len: usize,
    pub effective_len: usize,
}

fn instructions(options: Option<&ResponsesRequestOptions>) -> Option<&str> {
    options
        .and_then(|opts| opts.instructions.as_deref())
        .map(str::trim)
        .filter(|text| !text.is_empty())
}

pub fn select_responses_input_messages<'a>(
    messages: &'a [Message],
    responses_options: Option<&'a ResponsesRequestOptions>,
) -> ResponsesInputSelection<'a> {
    select_input(messages, responses_options, instructions(responses_options))
}

fn select_input<'a>(
    messages: &'a [Message],
    options: Option<&'a ResponsesRequestOptions>,
    instructions: Option<&str>,
) -> ResponsesInputSelection<'a> {
    let (messages, source) = match options.and_then(|opts| opts.input_messages.as_deref()) {
        Some(input) => (input, ResponsesInputSource::Explicit),
        None => (messages, ResponsesInputSource::Generic),
    };
    let duplicate = source == ResponsesInputSource::Generic
        && messages.first().is_some_and(|first| {
            first.role == Role::System && Some(first.content.trim()) == instructions
        });
    let input_messages = if duplicate {
        tracing::info!(
            target: super::LOG_TARGET,
            input_source = "generic",
            original_len = messages.len(),
            "Responses input fallback removed duplicated leading system message matching top-level instructions"
        );
        &messages[1..]
    } else {
        messages
    };
    ResponsesInputSelection {
        input_messages,
        source,
        fallback_removed_duplicate_system: duplicate,
        original_len: messages.len(),
        effective_len: input_messages.len(),
    }
}

/// Apply the final provider-family boundary before a shared Responses request
/// is lowered. OpenAI and Copilot use the same wire protocol but must never
/// share native loading/cache state.
pub fn retain_provider_transcript_family(
    options: &mut ResponsesRequestOptions,
    family: ProviderFamily,
) {
    options.provider_transcript_groups.retain(|group| {
        group.family() == family && group.protocol() == ProviderProtocol::OpenAiResponsesV1
    });
}

/// Build a standard Responses API streaming request body.
#[allow(clippy::too_many_arguments)]
pub fn build_responses_body(
    model: &str,
    messages: &[Message],
    tools: &[ToolSchema],
    max_output_tokens: Option<u32>,
    reasoning_effort: Option<ReasoningEffort>,
    responses_options: Option<&ResponsesRequestOptions>,
    parallel_tool_calls: Option<bool>,
    cache_plan: Option<&PromptCachePlan>,
) -> Value {
    build_responses_body_with_capability_loading(
        model,
        messages,
        tools,
        max_output_tokens,
        reasoning_effort,
        responses_options,
        parallel_tool_calls,
        cache_plan,
        CapabilityLoadingMode::LegacyFullCatalog,
        ResponsesToolSearchExecution::Client,
    )
}

/// Build a Responses request with an explicit provider-native capability
/// loading projection. The legacy wrapper above remains byte-compatible for
/// direct callers and compatibility fallbacks.
#[allow(clippy::too_many_arguments)]
pub fn build_responses_body_with_capability_loading(
    model: &str,
    messages: &[Message],
    tools: &[ToolSchema],
    max_output_tokens: Option<u32>,
    reasoning_effort: Option<ReasoningEffort>,
    responses_options: Option<&ResponsesRequestOptions>,
    parallel_tool_calls: Option<bool>,
    cache_plan: Option<&PromptCachePlan>,
    capability_loading_mode: CapabilityLoadingMode,
    tool_search_execution: ResponsesToolSearchExecution,
) -> Value {
    ResponsesRequest {
        model,
        messages,
        tools,
        max_output_tokens,
        reasoning_effort,
        responses_options,
        parallel_tool_calls,
        cache_plan,
        capability_loading_mode,
        tool_search_execution,
    }
    .build()
    .0
}

pub(crate) struct ResponsesRequest<'a> {
    pub model: &'a str,
    pub messages: &'a [Message],
    pub tools: &'a [ToolSchema],
    pub max_output_tokens: Option<u32>,
    pub reasoning_effort: Option<ReasoningEffort>,
    pub responses_options: Option<&'a ResponsesRequestOptions>,
    pub parallel_tool_calls: Option<bool>,
    pub cache_plan: Option<&'a PromptCachePlan>,
    pub capability_loading_mode: CapabilityLoadingMode,
    pub tool_search_execution: ResponsesToolSearchExecution,
}

impl<'a> ResponsesRequest<'a> {
    pub(crate) fn build(self) -> (Value, ResponsesInputSelection<'a>) {
        let Self {
            model,
            messages,
            tools,
            max_output_tokens,
            reasoning_effort,
            responses_options,
            parallel_tool_calls,
            cache_plan,
            capability_loading_mode,
            tool_search_execution,
        } = self;
        let instructions = instructions(responses_options);
        let selection = select_input(messages, responses_options, instructions);
        let explicit_cache_supported = supports_openai_explicit_prompt_cache(model);
        let raw_input = responses_options
            .filter(|_| explicit_cache_supported)
            .and_then(|options| options.raw_input_with_cache_breakpoints.as_ref());
        let (input, generated_breakpoints) = if let Some(raw) = raw_input {
            (raw.clone(), false)
        } else {
            let groups = responses_options
                .map(|opts| opts.provider_transcript_groups.as_slice())
                .unwrap_or_default();
            let (items, marked) = render_input(
                selection.input_messages,
                cache_plan.filter(|_| explicit_cache_supported),
                groups,
            );
            (Value::Array(items), marked)
        };
        let mut body = json!({
            "model": model,
            "input": input,
            "stream": true,
        });

        if let Some(instructions) = instructions {
            body["instructions"] = json!(instructions);
        }

        if let Some(previous_response_id) = responses_options
            .and_then(|opts| opts.previous_response_id.as_deref())
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            body["previous_response_id"] = json!(previous_response_id);
        }

        let projected_tools = match capability_loading_mode {
            CapabilityLoadingMode::LegacyFullCatalog
            | CapabilityLoadingMode::StickyFallback
            | CapabilityLoadingMode::StickyFallbackForRootChat => tools_to_responses_json(tools),
            CapabilityLoadingMode::Progressive => {
                tools_to_progressive_responses_json(tools, tool_search_execution)
            }
        };
        if !projected_tools.is_empty() {
            body["tools"] = json!(projected_tools);
            // Best-effort default; upstreams may ignore/override.
            body["tool_choice"] = json!("auto");
        }

        if let Some(parallel_tool_calls) = parallel_tool_calls {
            body["parallel_tool_calls"] = json!(parallel_tool_calls);
        }

        if let Some(max_tokens) = max_output_tokens {
            body["max_output_tokens"] = json!(max_tokens);
        }

        let reasoning_summary = responses_options
            .and_then(|opts| opts.reasoning_summary.as_deref())
            .map(str::trim)
            .filter(|summary| !summary.is_empty());
        if reasoning_effort.is_some() || reasoning_summary.is_some() {
            let mut reasoning = serde_json::Map::new();
            if let Some(effort) = reasoning_effort {
                reasoning.insert("effort".to_string(), json!(effort.as_str()));
            }
            if let Some(summary) = reasoning_summary {
                reasoning.insert("summary".to_string(), json!(summary));
            }
            body["reasoning"] = Value::Object(reasoning);
        }

        if let Some(include) = responses_options
            .and_then(|opts| opts.include.as_ref())
            .filter(|values| !values.is_empty())
        {
            body["include"] = json!(include);
        }

        if let Some(truncation) = responses_options
            .and_then(|opts| opts.truncation.as_deref())
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            body["truncation"] = json!(truncation);
        }

        if let Some(text_verbosity) = responses_options
            .and_then(|opts| opts.text_verbosity.as_deref())
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            body["text"] = json!({ "verbosity": text_verbosity });
        }

        let store = responses_options
            .and_then(|opts| opts.store)
            .unwrap_or(false);
        body["store"] = json!(store);

        if explicit_cache_supported {
            if let Some(prompt_cache_key) = responses_options
                .and_then(|opts| opts.prompt_cache_key.as_deref())
                .map(str::trim)
                .filter(|value| !value.is_empty())
            {
                body["prompt_cache_key"] = json!(prompt_cache_key);
            }

            let caller = responses_options.and_then(|opts| opts.prompt_cache_options.as_ref());
            // Caller fields win. Preserve non-object values for upstream validation.
            match caller {
                Some(Value::Object(fields)) if generated_breakpoints => {
                    let mut merged =
                        serde_json::Map::from_iter([("mode".to_owned(), json!("explicit"))]);
                    merged.extend(fields.clone());
                    body["prompt_cache_options"] = Value::Object(merged);
                }
                Some(value) => body["prompt_cache_options"] = value.clone(),
                None if generated_breakpoints => {
                    body["prompt_cache_options"] = json!({"mode":"explicit"})
                }
                None => {}
            }
        }

        (body, selection)
    }
}

/// Explicit prompt-cache controls were introduced for GPT-5.6 and later GPT
/// model families. Unknown aliases fail closed because older models reject the
/// fields with HTTP 400.
pub fn supports_openai_explicit_prompt_cache(model: &str) -> bool {
    let normalized = model
        .rsplit('/')
        .next()
        .unwrap_or(model)
        .trim()
        .to_ascii_lowercase();
    let Some(version) = normalized.strip_prefix("gpt-") else {
        return false;
    };
    let numeric = version
        .split(|character: char| !(character.is_ascii_digit() || character == '.'))
        .next()
        .unwrap_or("");
    let mut components = numeric.split('.');
    let Some(major) = components
        .next()
        .and_then(|component| component.parse::<u64>().ok())
    else {
        return false;
    };
    let minor = components
        .next()
        .and_then(|component| component.parse::<u64>().ok())
        .unwrap_or(0);
    major > 5 || major == 5 && minor >= 6
}
