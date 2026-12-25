//! Config-driven request override helpers shared by provider implementations.

mod controls;
mod headers;
mod patch;
mod path;
mod policy;
mod scope;
mod templates;
mod tool_selection;

#[cfg(test)]
mod tests;

pub(crate) use controls::{
    chat_completions_controls_overridden, messages_controls_overridden, validate_budgeted_overrides,
};
#[cfg(feature = "litellm-wire-types")]
pub(crate) use controls::{
    gemini_contents_overridden, gemini_reasoning_overridden, messages_reasoning_overridden,
};
pub use headers::{apply_overrides_to_header_map, apply_overrides_to_header_map_with_env};
pub(crate) use headers::{
    apply_overrides_to_session_headers, bind_catalog_limits, session_affinity,
};
pub(crate) use patch::configured_messages_output_limit;
pub use patch::{apply_overrides_to_body, apply_overrides_to_body_with_env};
pub(crate) use policy::mask_and_prepare_agent_request;
pub(crate) use tool_selection::configured_tool_selection;

const LOG_TARGET: &str = module_path!();

pub const ENDPOINT_CHAT_COMPLETIONS: &str = "chat_completions";
pub const ENDPOINT_RESPONSES: &str = "responses";
pub const ENDPOINT_MESSAGES: &str = "messages";
pub const ENDPOINT_STREAM_GENERATE_CONTENT: &str = "stream_generate_content";
pub const ENDPOINT_MODELS: &str = "models";
