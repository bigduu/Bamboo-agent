//! Terminal rendering never round-trips agent events through the wire format.
//! Only NDJSON needs that representation. Keep its exact JSON formatting.
use super::{AgentEvent, OutputMode, ReasoningProgress};
use std::io::Write;

#[derive(Default)]
pub(super) struct Console {
    pub(super) streamed_tokens: bool,
    reasoning: ReasoningProgress,
}

impl Console {
    pub(super) fn render(&mut self, output: OutputMode, event: &AgentEvent) {
        match output {
            OutputMode::StreamJson => {
                if let Ok(value) = serde_json::to_value(event) {
                    println!("{value}");
                }
            }
            OutputMode::Text => self.text(event),
            OutputMode::Json | OutputMode::Protocol => {}
        }
    }

    fn token(content: &str) {
        print!("{content}");
        let _ = std::io::stdout().flush();
    }

    fn text(&mut self, event: &AgentEvent) {
        use AgentEvent::*;
        match event {
            Token { content } => {
                self.streamed_tokens = true;
                Self::token(content);
            }
            ReasoningToken { content } => self.reasoning.observe(content),
            ToolStart { tool_name, .. } => eprintln!("\n⚙ {tool_name}"),
            ToolComplete { .. } => eprintln!("✔ tool done"),
            ToolError { error, .. } => eprintln!("✘ tool error: {error}"),
            SubAgentStarted {
                child_session_id, ..
            } => eprintln!("\n┌ actor {child_session_id} started"),
            SubAgentCompleted {
                child_session_id,
                status,
                ..
            } => eprintln!("└ actor {child_session_id} {status}"),
            // The legacy projection is only one level deep. A child's token
            // does not suppress the root's fallback reply.
            SubAgentEvent { event, .. } => match event.as_ref() {
                Token { content } => Self::token(content),
                ToolStart { tool_name, .. } => eprintln!("\n│ ⚙ {tool_name}"),
                ToolComplete { .. } => eprintln!("│ ✔ tool done"),
                _ => {}
            },
            Error { message } => eprintln!("\n✘ {message}"),
            _ => {}
        }
    }
}
