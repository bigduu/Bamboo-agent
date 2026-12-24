//! OpenAI Responses API request serialization + streaming parsing helpers.
//!
//! Some upstreams (notably newer "agent"/"codex" style models) only support the
//! OpenAI Responses API instead of Chat Completions. We normalize Responses SSE
//! events into [`crate::types::LLMChunk`] so the rest of Bamboo can stay provider-agnostic.

mod input;
mod parser;
mod prefix;
mod request;
mod tools;

// Keep the provider's log target stable across submodules.
const LOG_TARGET: &str = module_path!();

pub use input::messages_to_responses_input_json;
pub use parser::ResponsesSseParser;
pub use prefix::{
    ResponsesWirePrefixDiagnostic, ResponsesWirePrefixRelation, ResponsesWirePrefixTracker,
};
pub use request::{
    build_responses_body, build_responses_body_with_capability_loading,
    retain_provider_transcript_family, select_responses_input_messages,
    supports_openai_explicit_prompt_cache, ResponsesInputSelection, ResponsesInputSource,
};
pub(crate) use tools::scope_agent_tool_search_history;
pub use tools::{
    loaded_tool_to_responses_json, tools_to_progressive_responses_deferred_descriptors_json,
    tools_to_progressive_responses_footprint_json, tools_to_progressive_responses_json,
    tools_to_responses_json, ResponsesToolSearchExecution,
};

#[cfg(test)]
mod tests;
