use crate::error::AppError;
use bamboo_domain::JsonFields;
use bamboo_llm::api::models::{
    ChatMessage, Content, ContentPart, FunctionCall, ImageUrl, Role, ToolCall,
};
use serde_json::Value;

pub(super) fn role_str_to_openai_role(role: &str) -> Role {
    match role {
        "system" => Role::System,
        "assistant" => Role::Assistant,
        "tool" => Role::Tool,
        _ => Role::User,
    }
}

pub(in crate::handlers::openai) fn responses_input_to_chat_messages(
    input: Value,
) -> Result<Vec<ChatMessage>, AppError> {
    let items = match input {
        Value::Null => return Ok(vec![]),
        Value::String(text) => return Ok(vec![ChatMessage::new(Role::User, Content::Text(text))]),
        Value::Array(items) => items,
        _ => {
            return Err(AppError::bad_request(
                "Invalid `input`: expected string or array",
            ))
        }
    };
    let mut messages = Vec::new();
    for item in items {
        let obj = match item {
            Value::String(text) => {
                messages.push(ChatMessage::new(Role::User, Content::Text(text)));
                continue;
            }
            Value::Object(obj) => obj,
            _ => continue,
        };

        // Check `type` field first for function_call / function_call_output items
        let item_type = obj.str_field("type").unwrap_or("message");

        if item_type == "function_call" {
            let call_id = obj.str_field("call_id").unwrap_or("").to_string();
            let name = obj.str_field("name").unwrap_or("").to_string();
            let arguments = obj.str_field("arguments").unwrap_or("").to_string();

            let call = ToolCall {
                id: call_id,
                tool_type: "function".to_string(),
                function: FunctionCall { name, arguments },
            };

            // A function_call item belongs to the assistant turn immediately
            // preceding it. Attach it there — one assistant message per turn
            // with ALL of its tool_calls. Emitting one single-call assistant
            // message per item breaks parallel tool calls: Chat-Completions
            // upstreams reject an assistant tool_calls message that is not
            // immediately followed by its tool results (#525).
            if let Some(last) = messages
                .last_mut()
                .filter(|m| matches!(m.role, Role::Assistant))
            {
                last.tool_calls.get_or_insert_default().push(call);
            } else {
                messages.push(ChatMessage {
                    phase: Some("commentary".to_string()),
                    tool_calls: Some(vec![call]),
                    ..ChatMessage::new(Role::Assistant, Content::Text(String::new()))
                });
            }
            continue;
        }

        if item_type == "function_call_output" {
            let call_id = obj.str_field("call_id").unwrap_or("").to_string();
            // `output` is a string OR an array of content parts
            // (`[{type:"output_text", text}]`). Flatten parts to text instead
            // of silently degrading non-string shapes to "" (#525).
            let output = match obj.get("output") {
                None | Some(Value::Null) => String::new(),
                Some(Value::String(text)) => text.clone(),
                Some(Value::Array(parts)) => parts
                    .iter()
                    .filter_map(|part| part.as_object())
                    .filter_map(|part| part.str_field("text"))
                    .collect(),
                // Any other shape: keep the raw JSON rather than dropping it.
                Some(other) => other.to_string(),
            };

            messages.push(ChatMessage {
                tool_call_id: Some(call_id),
                ..ChatMessage::new(Role::Tool, Content::Text(output))
            });
            continue;
        }

        // An item with an explicitly unknown `type` (Codex round-trips
        // `reasoning` items, the spec has `web_search_call`, …) must be
        // skipped: falling into the message branch fabricates an empty user
        // message that pollutes the conversation (#525). Items WITHOUT a
        // `type` key defaulted to "message" above and keep flowing.
        if item_type != "message" {
            tracing::debug!(item_type, "Skipping unsupported Responses input item type");
            continue;
        }

        // Default: treat as message item
        let role = obj
            .str_field("role")
            .map_or(Role::User, role_str_to_openai_role);
        let phase = if matches!(role, Role::Assistant) {
            obj.str_field("phase")
                .and_then(bamboo_domain::trim_nonempty_owned)
        } else {
            None
        };

        let content = match obj.get("content") {
            Some(Value::String(text)) => Content::Text(text.clone()),
            Some(Value::Array(parts)) => {
                let parts: Vec<_> = parts.iter().filter_map(response_content_part).collect();
                if parts.is_empty() {
                    Content::Text(String::new())
                } else {
                    Content::Parts(parts)
                }
            }
            _ => Content::Text(String::new()),
        };
        messages.push(ChatMessage {
            phase,
            ..ChatMessage::new(role, content)
        });
    }

    Ok(messages)
}

fn response_content_part(value: &Value) -> Option<ContentPart> {
    let part = value.as_object()?;
    let text = match part.str_field("type")? {
        "input_text" | "output_text" | "text" => part.str_field("text")?,
        "refusal" => part.get("refusal").or_else(|| part.get("text"))?.as_str()?,
        "input_image" | "image_url" => {
            let image = part.get("image_url")?;
            let url = image.get("url").unwrap_or(image).as_str()?;
            return Some(ContentPart::ImageUrl {
                image_url: ImageUrl {
                    url: url.to_string(),
                    detail: None,
                },
            });
        }
        _ => return None,
    };
    Some(ContentPart::Text {
        text: text.to_string(),
    })
}
