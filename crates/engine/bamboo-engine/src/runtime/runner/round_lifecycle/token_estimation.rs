#[cfg(test)]
mod tests {
    use crate::runtime::token_estimation::{estimate_completion_tokens, estimate_prompt_tokens};
    use bamboo_agent_core::tools::ToolCall;
    use bamboo_agent_core::Message;

    #[test]
    fn estimate_prompt_tokens_counts_messages() {
        let messages = vec![
            Message::system("You are an assistant."),
            Message::user("Explain this code."),
        ];
        let tokens = estimate_prompt_tokens(&messages);
        assert!(tokens > 0);
    }

    #[test]
    fn estimate_completion_tokens_includes_tool_call_payload() {
        let call = ToolCall::function("call-1", "Read", r#"{"file_path":"/tmp/a.rs"}"#);

        let content_only = estimate_completion_tokens("done", &[]);
        let with_tool = estimate_completion_tokens("done", &[call]);

        assert!(with_tool >= content_only);
    }
}
