//! Request-only previews of completed command output. The original tool rows
//! remain the source of truth for persistence, the context ledger and replay.
use super::{
    session_previous_response_id, Message, ProviderProtocol, Role, Session, ToolHistoryProjection,
    ToolSchema,
};
use bamboo_compression::{TiktokenTokenCounter, TokenCounter};
use bamboo_domain::{session::history::is_hidden_from_ui, SessionKind};
use bamboo_tools::tools::exec_command::ExecCommandScope;
use serde_json::Value;
use std::collections::HashSet;

#[cfg(test)]
mod tests;

const RECENT_BATCHES: usize = 2;
const STEP: usize = 4;

pub(super) fn for_request(
    session: &Session,
    messages: &[Message],
    wire: &[ToolSchema],
    native_protocol: Option<ProviderProtocol>,
    discovery_only: bool,
) -> ToolHistoryProjection {
    let Some(scope) = ExecCommandScope::current() else {
        return ToolHistoryProjection::new();
    };
    if !scope.has_receipt_archive(&session.id)
        || !can_read_receipts(session, wire, native_protocol, discovery_only)
    {
        return ToolHistoryProjection::new();
    }
    project(messages, |id, output| {
        scope.receipt_preview(&session.id, id, output)
    })
}

fn can_read_receipts(
    session: &Session,
    wire: &[ToolSchema],
    native_protocol: Option<ProviderProtocol>,
    discovery_only: bool,
) -> bool {
    // Use the declared wire tools. A capability available via discovery,
    // another Session or a previous round cannot recover this preview.
    let mut readers = wire
        .iter()
        .filter(|schema| schema.function.name == "write_stdin");
    let Some(reader) = readers.next() else {
        return false;
    };
    let params = &reader.function.parameters;
    !discovery_only
        && native_protocol.is_none()
        && session.provider_transcript.groups().is_empty()
        && session_previous_response_id(session).is_none()
        && session.kind == SessionKind::Root
        && session.authority_identity.is_ordinary()
        && session.supervisor_management.is_none()
        && !session.root_orchestration_only
        && session.allows_model_tool_execution("write_stdin")
        && readers.next().is_none()
        && reader.schema_type == "function"
        && params["properties"]["session_id"]["type"] == "string"
        && ["command_id", "output_offset"]
            .iter()
            .all(|key| params["properties"][*key]["type"] == "integer")
}

// Validate the conversation before selecting any receipts. In particular, a
// missing, duplicate or orphaned result cannot age other batches out of the tail.
fn older_batches(messages: &[Message]) -> Option<Vec<&[Message]>> {
    let mut ids = HashSet::new();
    if messages
        .iter()
        .any(|m| m.id.is_empty() || !ids.insert(m.id.as_str()))
    {
        return None;
    }
    let request = messages
        .iter()
        .rposition(bamboo_domain::is_new_user_request)?;
    let mut rows = &messages[request + 1..];
    let mut batches = Vec::new();
    let mut calls_seen = HashSet::new();
    while let Some((first, rest)) = rows.split_first() {
        if first.role == Role::Tool || first.tool_call_id.is_some() {
            return None;
        }
        let calls = first.tool_calls.as_deref().unwrap_or_default();
        if calls.is_empty() {
            rows = rest;
            continue;
        }
        if first.role != Role::Assistant {
            return None;
        }
        let mut pending = HashSet::new();
        for call in calls {
            if call.id.is_empty() || !calls_seen.insert(&call.id) {
                return None;
            }
            pending.insert(&call.id);
        }
        for result in rest.get(..calls.len())? {
            if result.role != Role::Tool
                || result.tool_calls.is_some()
                || !pending.remove(result.tool_call_id.as_ref()?)
            {
                return None;
            }
        }
        batches.push(&rows[..=calls.len()]);
        rows = &rest[calls.len()..];
    }
    // Advance in groups to avoid changing the cacheable history every round.
    let eligible = batches.len().saturating_sub(RECENT_BATCHES) / STEP * STEP;
    batches.truncate(eligible);
    Some(batches)
}

fn project(
    messages: &[Message],
    mut preview: impl FnMut(u64, &str) -> Option<Value>,
) -> ToolHistoryProjection {
    let mut replacements = ToolHistoryProjection::new();
    // One allowance per retained command. A duplicated historical row with
    // another tool call ID must not multiply the same archive allocation.
    let mut claimed = HashSet::new();
    for batch in older_batches(messages).unwrap_or_default() {
        if batch.iter().any(|row| {
            row.never_compress
                || row.compressed
                || is_hidden_from_ui(row)
                || row.content_parts.is_some()
        }) {
            continue;
        }
        let calls = batch[0].tool_calls.as_deref().unwrap_or_default();
        for row in &batch[1..] {
            if row.tool_success != Some(true)
                || !calls.iter().any(|call| {
                    call.function.name == "exec_command"
                        && row.tool_call_id.as_ref() == Some(&call.id)
                })
            {
                continue;
            }
            if let Some(text) = shorter_receipt(&row.content, &mut |id, output| {
                if claimed.contains(&id) {
                    return None;
                }
                let fields = preview(id, output)?;
                claimed.insert(id);
                Some(fields)
            }) {
                replacements.insert(row.id.clone(), (row.content.clone(), text));
            }
        }
    }
    replacements
}

fn shorter_receipt(
    original: &str,
    preview: &mut impl FnMut(u64, &str) -> Option<Value>,
) -> Option<String> {
    // Reject mixed output, including appended post-tool feedback. Preserve
    // the entire envelope on any uncertainty about completion or evidence.
    let mut receipt: Value = serde_json::from_str(original).ok()?;
    if receipt["status"] != "completed"
        || receipt["exit_code"] != 0
        || receipt
            .get("output_omitted_bytes")
            .is_some_and(|n| n.as_u64() != Some(0))
        || [
            "session_id",
            "polling",
            "error",
            "output_log",
            "context_preview",
            "verification",
            "behavior",
            "host_observation",
            "assumption_check",
        ]
        .iter()
        .any(|key| receipt.get(*key).is_some())
    {
        return None;
    }
    let Value::Object(mut fields) =
        preview(receipt["command_id"].as_u64()?, receipt["output"].as_str()?)?
    else {
        return None;
    };
    // Only the archive can issue the handle. Do not let it overwrite status,
    // command identity or any other evidence in the original receipt.
    for key in ["output", "context_preview", "output_log"] {
        receipt[key] = fields.remove(key)?;
    }
    let text = receipt.to_string();
    let counter = TiktokenTokenCounter::default();
    (text.len() < original.len() && counter.count_text(&text) < counter.count_text(original))
        .then_some(text)
}
