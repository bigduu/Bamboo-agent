//! Protocol conversion traits and types.
//!
//! This module defines the hub-and-spoke conversion architecture where all provider-specific
//! types convert to/from internal types (agent_core).
//!
//! # Architecture
//!
//! ```text
//! Provider Types (OpenAI, Anthropic, etc.)
//!     ↕
//! Internal Types (bamboo_domain::Message, ToolSchema)
//! ```

mod anthropic;
mod errors;
pub mod gemini;
pub mod llama_cpp;
mod openai;

pub use anthropic::AnthropicProtocol;
pub use errors::{ProtocolError, ProtocolResult};
pub use gemini::GeminiProtocol;
pub use openai::OpenAIProtocol;

use bamboo_domain::Message;

/// Extract the declared media type and payload. Each protocol still decides
/// how to handle an ordinary URL or an unrecognized data URL.
pub(crate) fn parse_data_url_base64(url: &str) -> Option<(String, String)> {
    let rest = url.strip_prefix("data:")?;
    let (meta, data) = rest.split_once(',')?;
    let data = data.trim();
    if data.is_empty() {
        return None;
    }

    let mut mime_type = "application/octet-stream";
    let mut is_base64 = false;
    for (idx, seg) in meta.split(';').enumerate() {
        let segment = seg.trim();
        if idx == 0 && !segment.is_empty() && !segment.eq_ignore_ascii_case("base64") {
            mime_type = segment;
        }
        if segment.eq_ignore_ascii_case("base64") {
            is_base64 = true;
        }
    }

    if !is_base64 {
        return None;
    }

    Some((mime_type.to_string(), data.to_string()))
}

/// Trait for converting provider-specific types to internal types.
///
/// This is the "spoke → hub" conversion.
pub trait FromProvider<T>: Sized {
    /// Convert from provider-specific type to internal type.
    fn from_provider(value: T) -> ProtocolResult<Self>;
}

/// Trait for converting internal types to provider-specific types.
///
/// This is the "hub → spoke" conversion.
pub trait ToProvider<T>: Sized {
    /// Convert from internal type to provider-specific type.
    fn to_provider(&self) -> ProtocolResult<T>;
}

/// Batch conversion for multiple messages.
pub trait FromProviderBatch<T>: Sized {
    fn from_provider_batch(values: Vec<T>) -> ProtocolResult<Vec<Self>>;
}

/// Batch conversion for multiple messages.
pub trait ToProviderBatch<T>: Sized {
    fn to_provider_batch(&self) -> ProtocolResult<Vec<T>>;
}

// Implement batch conversion for specific types

impl FromProviderBatch<crate::api::models::ChatMessage> for Message {
    fn from_provider_batch(
        values: Vec<crate::api::models::ChatMessage>,
    ) -> ProtocolResult<Vec<Self>> {
        values.into_iter().map(Self::from_provider).collect()
    }
}

impl ToProviderBatch<crate::api::models::ChatMessage> for Vec<Message> {
    fn to_provider_batch(&self) -> ProtocolResult<Vec<crate::api::models::ChatMessage>> {
        self.iter().map(|msg| msg.to_provider()).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::parse_data_url_base64;

    #[test]
    fn inline_images_require_a_base64_flag_and_nonempty_payload() {
        for url in [
            "data:image/png,AA==",
            "data:base64,  ",
            "data:image/png;base64",
            "https://example.invalid/image",
        ] {
            assert_eq!(parse_data_url_base64(url), None);
        }
        assert_eq!(
            parse_data_url_base64("data:base64, AA== "),
            Some(("application/octet-stream".into(), "AA==".into()))
        );
        assert_eq!(
            parse_data_url_base64("data: image/png ; charset=utf-8 ; BASE64, AA== "),
            Some(("image/png".into(), "AA==".into()))
        );
    }
}
