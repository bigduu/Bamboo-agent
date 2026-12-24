//! OpenAI-compatible request serialization helpers.
//!
//! Many providers (OpenAI, GitHub Copilot, etc.) accept a request/stream shape that is compatible
//! with OpenAI's chat completions API. These helpers build a "compat" JSON body without leaking
//! internal `bamboo_domain::Message` fields (like `id` / `created_at`).

mod corrections;
mod frames;
mod request;
mod terminal;

const LOG_TARGET: &str = module_path!();

pub(crate) use corrections::{
    looks_like_responses_only_error, send_chat_completions, use_chat_completion_limit,
    ChatCompletionsCorrection, ChatCompletionsResponse,
};
pub(crate) use frames::parse_chat_frame;
pub use frames::{
    parse_openai_compat_chunk, parse_openai_compat_chunk_multi,
    parse_openai_compat_sse_data_lenient, parse_openai_compat_sse_data_lenient_multi,
    parse_openai_compat_sse_data_strict, parse_openai_compat_sse_data_strict_multi,
    OpenAICompatStreamChunk,
};
#[cfg(feature = "litellm-wire-types")]
pub(crate) use request::build_litellm_chat_body;
pub use request::{
    build_openai_compat_body, messages_to_openai_compat_json, tools_to_openai_compat_json,
};
pub use terminal::openai_compat_chat_stream_from_sse;
#[cfg(test)]
mod tests;
