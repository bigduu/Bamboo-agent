use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Anthropic model mapping configuration.
///
/// Used to map OpenAI-compatible model ids (e.g. "claude-3-opus") to the actual
/// upstream Anthropic model id that should be used by the provider.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct AnthropicModelMapping {
    #[serde(default)]
    pub mappings: HashMap<String, String>,
}

/// Gemini model mapping configuration.
///
/// Used to map OpenAI-compatible model ids (e.g. "gemini-pro") to the actual
/// upstream Gemini model id that should be used by the provider.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct GeminiModelMapping {
    #[serde(default)]
    pub mappings: HashMap<String, String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_mappings_accept_missing_and_custom_entries() {
        for input in [
            serde_json::json!({}),
            serde_json::json!({"mappings":{"alias":"actual"}}),
        ] {
            let expected = input
                .get("mappings")
                .cloned()
                .unwrap_or_else(|| serde_json::json!({}));
            let anthropic: AnthropicModelMapping = serde_json::from_value(input.clone()).unwrap();
            let gemini: GeminiModelMapping = serde_json::from_value(input).unwrap();
            assert_eq!(serde_json::to_value(&anthropic.mappings).unwrap(), expected);
            assert_eq!(gemini.mappings, anthropic.mappings);
            let wire = serde_json::json!({"mappings":expected});
            assert_eq!(serde_json::to_value(anthropic).unwrap(), wire);
            assert_eq!(serde_json::to_value(gemini).unwrap(), wire);
        }
    }
}
