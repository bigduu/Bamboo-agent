//! Request-only previews of completed command output. The original tool rows
//! remain the source of truth for persistence, the context ledger and replay.
use super::{
    session_previous_response_id, ContextManagementStrategy, Message, ProviderProtocol, Role,
    Session, ToolHistoryProjection, ToolSchema,
};
use bamboo_compression::{TiktokenTokenCounter, TokenCounter};
use bamboo_domain::{session::history::is_hidden_from_ui, SessionKind};
use bamboo_tools::tools::exec_command::{ArgumentPreviewBudget, ExecCommandScope};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};

#[cfg(test)]
mod tests;

const RECENT_BATCHES: usize = 2;
const STEP: usize = 4;
// Soft limit on the serialized, recoverable receipt history before the
// protected tail. Preview metadata and the remaining excerpts also cost bytes.
const RECEIPT_BUDGET_BYTES: usize = 8 * 1024;

pub(super) fn for_request(
    session: &Session,
    messages: &[Message],
    wire: &[ToolSchema],
    native_protocol: Option<ProviderProtocol>,
    discovery_only: bool,
    strategy: ContextManagementStrategy,
) -> TranscriptProjection {
    let Some(scope) = ExecCommandScope::current() else {
        return TranscriptProjection::default();
    };
    if !scope.has_receipt_archive(&session.id)
        || !can_read_receipts(session, wire, native_protocol, discovery_only)
    {
        return TranscriptProjection::default();
    }
    let results = project(messages, strategy, |id, output| {
        scope.receipt_preview(&session.id, id, output)
    });
    let mut history = TranscriptProjection {
        results,
        ..Default::default()
    };
    if scope.has_argument_archive(&session.id) {
        let Some(under_pressure) = history.context_pressure(session, messages) else {
            return history;
        };
        let mut budget = ArgumentPreviewBudget::new(under_pressure);
        history.project_arguments(&session.messages, messages, |id, output, call, text| {
            scope.argument_preview_with_budget(&session.id, id, output, call, text, &mut budget)
        });
    }
    history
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
        && !session.is_project_manager_session()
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
fn batches_before_tail(messages: &[Message]) -> Option<Vec<&[Message]>> {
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
    batches.truncate(batches.len().saturating_sub(RECENT_BATCHES));
    Some(batches)
}

// Advance in groups to avoid changing the cacheable history every round.
// Arguments always follow this boundary, independent of output pressure.
fn grouped_len(count: usize) -> usize {
    count / STEP * STEP
}

fn older_batches(messages: &[Message]) -> Option<Vec<&[Message]>> {
    let mut batches = batches_before_tail(messages)?;
    batches.truncate(grouped_len(batches.len()));
    Some(batches)
}

fn protected(row: &Message) -> bool {
    row.never_compress || row.compressed || is_hidden_from_ui(row) || row.content_parts.is_some()
}

#[derive(Default)]
pub(super) struct TranscriptProjection {
    pub(super) board: Option<bamboo_orchestration::managed_session::board::BoardProjection>,
    pub(super) results: ToolHistoryProjection,
    pub(super) arguments: BTreeMap<String, ArgumentPreview>,
    pub(super) child_notices: BTreeMap<String, (String, String)>,
}

pub(super) struct ArgumentPreview {
    assistant: String,
    result: String,
    receipt: String,
    original: String,
    pub(super) marker: String,
}

impl TranscriptProjection {
    pub(super) fn is_empty(&self) -> bool {
        self.board.is_none()
            && self.results.is_empty()
            && self.arguments.is_empty()
            && self.child_notices.is_empty()
    }

    pub(super) fn message_tokens(&self, messages: &[Message]) -> u32 {
        let counter = TiktokenTokenCounter::default();
        let counter = super::ProviderPreparedTokenCounter(&counter);
        if self.is_empty() {
            return counter.count_messages(messages);
        }
        let mut projected = messages.to_vec();
        self.apply(&mut projected);
        if let Some(board) = &self.board {
            board.apply(&mut projected);
        }
        counter.count_messages(&projected)
    }

    // An old command may be the only record of a state change. First account
    // for normal output previews, with arguments still intact. A previous
    // fit's token total can already include shortened arguments.
    fn context_pressure(&self, session: &Session, messages: &[Message]) -> Option<bool> {
        // A request plus one assistant/result pair per batch is the
        // smallest history in which any argument can be eligible.
        if messages.len() <= 2 * (RECENT_BATCHES + STEP) {
            return None;
        }
        let trigger = session
            .effective_token_budget()?
            .compression_trigger_context_tokens();
        (trigger > 0).then(|| self.message_tokens(messages) >= trigger)
    }

    fn project_arguments(
        &mut self,
        source: &[Message],
        messages: &[Message],
        mut preview: impl FnMut(u64, &str, &str, &str) -> Option<String>,
    ) {
        // Only copy intact, model-visible calls. A prepared context may
        // itself contain redactions, compacted rows or a different tail.
        let mut originals = BTreeMap::new();
        for batch in older_batches(source).unwrap_or_default() {
            if !batch.iter().any(protected) {
                for row in batch {
                    originals.insert(&row.id, row);
                }
            }
        }
        let counter = TiktokenTokenCounter::default();
        for batch in older_batches(messages).unwrap_or_default() {
            if batch.iter().any(protected)
                || !batch.iter().all(|row| {
                    originals.get(&row.id).is_some_and(|before| {
                        before.role == row.role
                            && before.tool_success == row.tool_success
                            && before.tool_call_id == row.tool_call_id
                            && before.tool_calls == row.tool_calls
                            && before.content == row.content
                    })
                })
            {
                continue;
            }
            let calls = batch[0].tool_calls.as_deref().unwrap_or_default();
            for row in &batch[1..] {
                let Some(call) = calls.iter().find(|c| {
                    c.tool_type == "function"
                        && c.function.name == "exec_command"
                        && row.tool_call_id.as_ref() == Some(&c.id)
                }) else {
                    continue;
                };
                let original = &call.function.arguments;
                if row.tool_success != Some(true) || original.len() < 1536 {
                    continue;
                }
                let Some(receipt) = eligible_receipt(&row.content) else {
                    continue;
                };
                let (Some(id), Some(output)) =
                    (receipt["command_id"].as_u64(), receipt["output"].as_str())
                else {
                    continue;
                };
                let Some(marker) = preview(id, output, &call.id, original) else {
                    continue;
                };
                if marker.len() + 512 > original.len()
                    || counter.count_text(&marker) + 64 > counter.count_text(original)
                {
                    continue;
                }
                self.arguments.insert(
                    call.id.clone(),
                    ArgumentPreview {
                        assistant: batch[0].id.clone(),
                        result: row.id.clone(),
                        receipt: row.content.clone(),
                        original: original.clone(),
                        marker,
                    },
                );
            }
        }
    }

    pub(super) fn apply(&self, messages: &mut [Message]) {
        if !self.child_notices.is_empty() {
            for row in messages.iter_mut().filter(|m| super::team_outcome(m)) {
                if let Some((original, compact)) = self.child_notices.get(&row.id) {
                    if &row.content == original {
                        row.content.clone_from(compact);
                    }
                }
            }
        }
        if !self.arguments.is_empty() {
            let mut valid = HashSet::new();
            for batch in older_batches(messages).unwrap_or_default() {
                if batch.iter().any(protected) {
                    continue;
                }
                for row in &batch[1..] {
                    if let Some((key, change)) = row
                        .tool_call_id
                        .as_ref()
                        .and_then(|id| self.arguments.get_key_value(id))
                    {
                        if batch[0].id == change.assistant
                            && row.id == change.result
                            && row.content == change.receipt
                            && row.tool_success == Some(true)
                        {
                            valid.insert(key);
                        }
                    }
                }
            }
            for row in messages.iter_mut() {
                for call in row.tool_calls.iter_mut().flatten() {
                    if valid.contains(&call.id) {
                        let change = &self.arguments[&call.id];
                        if row.id == change.assistant
                            && call.function.name == "exec_command"
                            && call.tool_type == "function"
                            && call.function.arguments == change.original
                        {
                            call.function.arguments.clone_from(&change.marker);
                        }
                    }
                }
            }
        }
        super::project_tool_history(messages, &self.results);
    }
}

fn project(
    messages: &[Message],
    strategy: ContextManagementStrategy,
    mut preview: impl FnMut(u64, &str) -> Option<Value>,
) -> ToolHistoryProjection {
    let mut replacements = ToolHistoryProjection::new();
    // One allowance per retained command. A duplicated historical row with
    // another tool call ID must not multiply the same archive allocation.
    let mut claimed = HashSet::new();
    let mut batches = batches_before_tail(messages).unwrap_or_default();
    let grouped = grouped_len(batches.len());
    if strategy != ContextManagementStrategy::StateFirst {
        batches.truncate(grouped);
    }

    // Recompute from this request, never from the number of planning passes.
    // Only a confirmed, cheaper replacement can compete for the budget.
    let mut used = 0usize;
    let mut pending = Vec::new();
    for (index, batch) in batches.into_iter().enumerate() {
        if batch.iter().any(protected) {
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
                if index < grouped {
                    used = used.saturating_add(text.len());
                    replacements.insert(row.id.clone(), (row.content.clone(), text));
                } else {
                    used = used.saturating_add(row.content.len());
                    pending.push((row, text));
                }
            }
        }
    }
    // Only advance the output boundary as far as needed, oldest first.
    // If even all previews exceed the allowance, keep every recovery handle.
    for (row, text) in pending {
        if used <= RECEIPT_BUDGET_BYTES {
            break;
        }
        used = used.saturating_sub(row.content.len() - text.len());
        replacements.insert(row.id.clone(), (row.content.clone(), text));
    }
    replacements
}

fn eligible_receipt(original: &str) -> Option<Value> {
    // Reject mixed output, including appended post-tool feedback. Preserve
    // the entire envelope on any uncertainty about completion or evidence.
    let receipt: Value = serde_json::from_str(original).ok()?;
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
            "assumption_request",
            "assumption_check",
        ]
        .iter()
        .any(|key| receipt.get(*key).is_some())
    {
        return None;
    }
    Some(receipt)
}

fn shorter_receipt(
    original: &str,
    preview: &mut impl FnMut(u64, &str) -> Option<Value>,
) -> Option<String> {
    let mut receipt = eligible_receipt(original)?;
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
