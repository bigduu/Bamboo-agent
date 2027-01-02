use actix_web::Error as ActixError;
use bytes::Bytes;

use super::super::response::{model_response, text_part, tool_call_part};
use bamboo_agent_core::tools::ToolCall;
use bamboo_llm::protocol::gemini::GeminiResponse;

pub(super) fn token_chunk_bytes(token: String) -> Result<Bytes, ActixError> {
    encode_chunk(model_response(vec![text_part(token)], false))
}

pub(super) fn tool_call_chunk_bytes(tool_call: ToolCall) -> Result<Bytes, ActixError> {
    encode_chunk(model_response(vec![tool_call_part(tool_call)], false))
}

pub(super) fn done_chunk_bytes() -> Bytes {
    let chunk = model_response(Vec::new(), true);
    let json = serde_json::to_string(&chunk).unwrap_or_default();
    Bytes::from(format!("data: {json}\n\n"))
}

pub(super) fn stream_error(message: String) -> ActixError {
    ActixError::from(std::io::Error::other(message))
}

fn encode_chunk(chunk: GeminiResponse) -> Result<Bytes, ActixError> {
    let json = serde_json::to_string(&chunk)
        .map_err(|error| stream_error(format!("JSON error: {error}")))?;
    Ok(Bytes::from(format!("data: {json}\n\n")))
}
