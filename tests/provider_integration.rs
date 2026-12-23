//! LLM Provider integration tests
//!
//! Tests for LLM provider integrations and protocol conversions.

#[cfg(test)]
mod tests {
    #[test]
    fn test_message_conversion() {
        use bamboo_agent::agent::Message;
        use bamboo_llm::api::models::ChatMessage as OpenAIChatMessage;
        use bamboo_llm::protocol::ToProvider;

        let msg = Message::user("Test message");
        let openai_msg: OpenAIChatMessage = msg.to_provider().unwrap();

        // Verify we can convert internal messages to the OpenAI-compatible API model.
        assert_eq!(openai_msg.role, bamboo_llm::api::models::Role::User);
    }

    #[test]
    fn test_available_providers() {
        assert_eq!(
            bamboo_llm::AVAILABLE_PROVIDERS,
            ["openai", "anthropic", "gemini"]
        );
    }

    #[test]
    fn test_llm_error_types() {
        use bamboo_llm::LLMError;

        // Test error variants - using proper construction methods
        let api_error = LLMError::Api("Rate limit exceeded".to_string());
        let auth_error = LLMError::Auth("Invalid API key".to_string());
        let stream_error = LLMError::Stream("Stream closed".to_string());

        // Verify error messages
        assert!(api_error.to_string().contains("API"));
        assert!(auth_error.to_string().contains("Authentication"));
        assert!(stream_error.to_string().contains("Stream"));
    }
}
