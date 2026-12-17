use super::{Receipt, Result, Role, Session, Value, MISSING, UNSAFE};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
};

// Parse the structured prefix only. PostToolUse can append feedback after
// the JSON object. A truncated object is never sufficient evidence.
fn payload(content: &str) -> Option<Value> {
    serde_json::Deserializer::from_str(content)
        .into_iter::<Value>()
        .next()?
        .ok()
}

pub(super) fn receipts(session: &Session, keep: usize, root: &Path) -> Result<Vec<Receipt>> {
    let mut calls = HashMap::new();
    let mut results = HashSet::new();
    let mut changes = Vec::new();
    for (position, message) in session.messages.iter().enumerate() {
        for call in message.tool_calls.iter().flatten() {
            let name = call.function.name.as_str();
            let tool = bamboo_tools::resolve_alias(name).unwrap_or(name);
            if message.role != Role::Assistant
                || call.id.is_empty()
                || results.contains(call.id.as_str())
                || calls
                    .insert(call.id.as_str(), (position, tool, &call.function.arguments))
                    .is_some()
            {
                return Err(MISSING);
            }
        }
        if !matches!(message.role, Role::Tool) {
            continue;
        }
        let call = message.tool_call_id.as_deref().unwrap_or_default();
        if !call.is_empty() && !results.insert(call) {
            return Err(MISSING);
        }
        let request = calls.remove(call);
        if position < keep {
            continue;
        }
        let value = payload(&message.content);
        let checkpoint = value.as_ref().and_then(|v| v.get("checkpoint"));
        let Some((start, op @ ("Write" | "Edit" | "Delete"), arguments)) = request else {
            if checkpoint.is_some() {
                return Err(MISSING);
            }
            continue;
        };
        if start < keep || message.tool_success != Some(true) {
            return Err(MISSING);
        }
        let key = checkpoint
            .and_then(|v| v.get("receipt_v1"))
            .and_then(Value::as_str)
            .ok_or(MISSING)?;
        let receipt = Receipt::load(key).map_err(|_| MISSING)?;
        if receipt.caller.session_id != session.id
            || receipt.caller.created_at != session.created_at
            || receipt.caller.authority_identity != session.authority_identity
            || receipt.caller.conversation_reset != session.conversation_reset
            || !receipt.caller.is_ordinary_root()
            || receipt.call != call
            || receipt.workspace != root
            || receipt.operation != op
            || (op == "Delete") != receipt.after.is_none()
        {
            return Err(UNSAFE);
        }
        let args = serde_json::from_str::<Value>(arguments).map_err(|_| MISSING)?;
        let path = Path::new(args["file_path"].as_str().ok_or(MISSING)?.trim());
        let parent = path.parent().ok_or(UNSAFE)?;
        if !path.is_absolute()
            || parent
                .canonicalize()
                .map_err(|_| UNSAFE)?
                .join(path.file_name().ok_or(UNSAFE)?)
                != receipt.file
        {
            return Err(UNSAFE);
        }
        changes.push(receipt);
    }
    if calls
        .values()
        .any(|(_, tool, _)| matches!(*tool, "Write" | "Edit" | "Delete"))
    {
        return Err(MISSING);
    }
    Ok(changes)
}
