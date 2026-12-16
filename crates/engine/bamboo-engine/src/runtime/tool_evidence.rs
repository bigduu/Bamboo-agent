//! Shared observation boundary for the final answer check and autonomous Goal review.
//! Preserve ambiguous pairs and raw receipts until each consumer applies its own bounds.

use std::collections::HashMap;

use bamboo_agent_core::{Message, Role, Session, ToolCall};

pub(super) fn current_turn(session: &Session) -> &[Message] {
    let start = session
        .messages
        .iter()
        .rposition(|message| {
            message.role == Role::User
                && !bamboo_domain::session::is_system_resume_message(message)
                && !matches!(
                    message
                        .metadata
                        .as_ref()
                        .and_then(|metadata| metadata.get("runtime_kind"))
                        .and_then(|kind| kind.as_str()),
                    Some(
                        "stop_hook_continuation"
                            | "run_budget_summary"
                            | "max_rounds_summary"
                            | "no_progress_continue"
                    )
                )
        })
        .unwrap_or(0);
    &session.messages[start..]
}

pub(super) struct Observation<'a> {
    pub id: &'a str,
    pub call: Option<&'a ToolCall>,
    pub batch: usize,
    pub observed_at: usize,
    pub result: Option<&'a Message>,
    pub count: usize,
    pub incomplete: bool,
}

pub(super) fn observations(messages: &[Message]) -> Vec<Observation<'_>> {
    let mut tools: Vec<Observation<'_>> = Vec::new();
    let mut indices: HashMap<&str, usize> = HashMap::new();
    for (batch, message) in messages.iter().enumerate() {
        if message.role == Role::Assistant {
            for call in message.tool_calls.iter().flatten() {
                if let Some(&index) = indices.get(call.id.as_str()) {
                    tools[index].incomplete = true;
                    tools[index].observed_at = batch;
                    continue;
                }
                indices.insert(call.id.as_str(), tools.len());
                tools.push(Observation {
                    id: &call.id,
                    call: Some(call),
                    batch,
                    observed_at: batch,
                    result: None,
                    count: 0,
                    incomplete: message.compressed,
                });
            }
        } else if message.role == Role::Tool {
            let Some(id) = message.tool_call_id.as_deref() else {
                continue;
            };
            let index = *indices.entry(id).or_insert_with(|| {
                tools.push(Observation {
                    id,
                    call: None,
                    batch,
                    observed_at: batch,
                    result: None,
                    count: 0,
                    incomplete: true,
                });
                tools.len() - 1
            });
            let record = &mut tools[index];
            record.observed_at = batch;
            record.count += 1;
            record.incomplete |= message.compressed || record.count > 1;
            record.result = Some(message);
        }
    }
    tools
}
