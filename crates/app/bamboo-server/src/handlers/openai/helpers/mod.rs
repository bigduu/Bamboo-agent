mod completion;
mod conversion;
mod parallel_tool_calls;
mod responses_input;
mod responses_options;
pub(crate) mod stream_utils;

pub(crate) use crate::handlers::llm_compat::parse_reasoning_effort;
pub(super) use completion::build_completion_response;
pub(super) use conversion::{convert_messages, convert_responses_tools, convert_tools};
pub(crate) use parallel_tool_calls::parse_parallel_tool_calls;
pub(super) use responses_input::responses_input_to_chat_messages;
pub(super) use responses_options::has_responses_prompt_cache_breakpoint;
pub(crate) use responses_options::parse_responses_request_options;
pub(super) use stream_utils::{convert_chunk_to_openai, now_unix_ts};
