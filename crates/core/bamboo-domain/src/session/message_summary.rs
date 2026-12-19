use std::collections::HashSet;

use super::{
    history::is_hidden_from_ui, is_new_user_request, message_summary_tool_work_pending, sha256_hex,
    CompressionEventKind, ConversationSummary, Message, Role, Session,
    INVALID_TOOL_CALLS_RUNTIME_KIND,
};

impl Message {
    /// Check the original row while its visibility and runtime markers exist.
    pub fn is_private_summary_source(&self) -> bool {
        match self.role {
            Role::User => is_hidden_from_ui(self) || !is_new_user_request(self),
            Role::Assistant => is_hidden_from_ui(self),
            _ => false,
        }
    }
}

impl Session {
    /// Project a summary into a model request without modifying its archive.
    /// Old message summaries could paraphrase hidden rows. Only an affected
    /// body is omitted, and later retrieval rows cannot have contributed to it.
    pub fn summary_for_prompt(&self) -> Option<&ConversationSummary> {
        let summary = self.conversation_summary.as_ref()?;
        if summary
            .visible_prose_sha256
            .as_ref()
            .is_some_and(|digest| *digest == sha256_hex(summary.content.as_bytes()))
        {
            return Some(summary);
        }
        let Some(owner) = self
            .compression_events
            .iter()
            .rposition(|event| event.kind != CompressionEventKind::RetrievalWindow)
        else {
            return Some(summary);
        };
        if self.compression_events[owner].kind != CompressionEventKind::MessageSummary {
            return Some(summary);
        }
        let later = self.compression_events[owner + 1..]
            .iter()
            .map(|event| event.id.as_str())
            .collect::<HashSet<_>>();
        let affected = self.messages.iter().any(|row| {
            row.compressed
                && !row.never_compress
                && row.is_private_summary_source()
                && !row.content.trim().is_empty()
                && !is_post_compaction_recovery(row)
                && !row
                    .compressed_by_event_id
                    .as_deref()
                    .is_some_and(|id| later.contains(id))
        });
        (!affected).then_some(summary)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum MessageSummaryToolProtocolError {
    #[error("the session has pending tool work")]
    PendingResults,
    #[error("{0}")]
    Invalid(&'static str),
}

/// Check the active tool exchange before projecting a message summary.
pub fn validate_message_summary_tool_protocol(
    session: &Session,
) -> Result<(), MessageSummaryToolProtocolError> {
    if message_summary_tool_work_pending(session) {
        return Err(MessageSummaryToolProtocolError::PendingResults);
    }
    pinned_tool_batch_rows(&session.messages, OrphanResults::Reject).map(|_| ())
}

/// Derive the exact eligible archive set for planning and durable commit.
/// Retain the latest user message, system rows, and explicit pins. A pin
/// anywhere in a complete tool batch protects every call and result in it.
pub fn message_summary_archive_message_ids(
    session: &Session,
) -> Result<HashSet<&str>, MessageSummaryToolProtocolError> {
    message_summary_archive_prefix_ids(session, session.messages.len())
}

/// Select the eligible rows using the user anchor and complete tool batches
/// as they stood at the checkpoint. Appended rows are retained in full.
pub fn message_summary_archive_prefix_ids(
    session: &Session,
    prefix_len: usize,
) -> Result<HashSet<&str>, MessageSummaryToolProtocolError> {
    use MessageSummaryToolProtocolError::{Invalid, PendingResults};

    if message_summary_tool_work_pending(session) {
        return Err(PendingResults);
    }
    let (prefix, suffix) = session
        .messages
        .split_at_checked(prefix_len)
        .ok_or(Invalid("the summary checkpoint exceeds the message array"))?;
    let pinned_rows = pinned_tool_batch_rows(prefix, OrphanResults::ArchiveUnpinned)?;
    if !suffix.is_empty() {
        // The prefix must end after all calls in its last tool batch. A
        // result appended after a call in the prefix cannot cross this cut.
        pinned_tool_batch_rows(suffix, OrphanResults::Reject)?;
    }
    let latest_user = prefix
        .iter()
        .rposition(|message| !message.compressed && message.role == Role::User);
    // Keep a failed retry and its actual user request across runtime
    // continuations. A new genuine request ends that retry's retention.
    let latest_request = prefix
        .iter()
        .rposition(|m| !m.compressed && is_new_user_request(m));
    let turn_start = latest_request.map_or(0, |index| index + 1);
    let latest_failure = prefix[turn_start..]
        .iter()
        .rposition(|m| {
            !m.compressed
                && m.role == Role::User
                && m.metadata.as_ref().is_some_and(|meta| {
                    meta["hidden_from_ui"] == true
                        && meta["runtime_kind"] == INVALID_TOOL_CALLS_RUNTIME_KIND
                })
        })
        .map(|offset| turn_start + offset);
    let mut archive = HashSet::new();
    let mut retained = HashSet::new();
    for (index, message) in session.messages.iter().enumerate() {
        if message.compressed {
            continue;
        }
        let ids = if index >= prefix_len
            || message.role == Role::System
            || Some(index) == latest_user
            || Some(index) == latest_failure
            || (latest_failure.is_some() && Some(index) == latest_request)
            || pinned_rows.contains(&index)
            || (message.never_compress && !is_post_compaction_recovery(message))
        {
            &mut retained
        } else {
            &mut archive
        };
        ids.insert(message.id.as_str());
    }
    if !archive.is_disjoint(&retained) {
        return Err(MessageSummaryToolProtocolError::Invalid(
            "a message identifier is shared by archived and retained rows",
        ));
    }
    Ok(archive)
}

/// Legacy generated recovery prose is retired when rebuilding a message summary.
pub fn is_post_compaction_recovery(message: &Message) -> bool {
    message.role == Role::Assistant && message.content.starts_with("[post-compaction-recovery]\n")
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OrphanResults {
    Reject,
    ArchiveUnpinned,
}

fn pinned_tool_batch_rows(
    messages: &[Message],
    orphan_results: OrphanResults,
) -> Result<HashSet<usize>, MessageSummaryToolProtocolError> {
    use MessageSummaryToolProtocolError::{Invalid, PendingResults};

    let latest_request = messages
        .iter()
        .rposition(|message| !message.compressed && is_new_user_request(message));
    let mut pending_calls = HashSet::new();
    let mut batch = Vec::new();
    let mut pinned_rows = HashSet::new();
    let batch_is_pinned = |rows: &[usize]| rows.iter().any(|&index| messages[index].never_compress);
    for (index, message) in messages.iter().enumerate() {
        if message.compressed {
            continue;
        }
        let calls = message.tool_calls.as_deref().unwrap_or_default();

        // Tool call IDs belong to one assistant batch. A missing result can
        // be left in the raw transcript only once a newer user turn supersedes
        // the batch. A synthetic runtime resume is part of the same turn.
        if matches!(message.role, Role::Assistant | Role::User) && !pending_calls.is_empty() {
            if latest_request.is_none_or(|request| index > request) {
                return Err(Invalid("a previous tool batch is missing results"));
            }
            if batch_is_pinned(&batch) {
                return Err(Invalid("a pinned tool batch is missing results"));
            }
            pending_calls.clear();
            batch.clear();
        }
        if !calls.is_empty() {
            if message.role != Role::Assistant {
                return Err(Invalid("tool calls have a non-assistant role"));
            }
            for call in calls {
                if call.id.is_empty() || !pending_calls.insert(call.id.as_str()) {
                    return Err(Invalid("tool calls have an empty or duplicate identifier"));
                }
            }
        }
        if message.role == Role::Tool {
            let id = message
                .tool_call_id
                .as_deref()
                .filter(|id| !id.is_empty())
                .ok_or(Invalid("a tool result has no call identifier"))?;
            if !pending_calls.remove(id) {
                // This row has no exchange to preserve. Archive its original
                // bytes separately, leaving the pending batch and its pins intact.
                if orphan_results == OrphanResults::ArchiveUnpinned && !message.never_compress {
                    continue;
                }
                return Err(Invalid("a tool result has no pending call in its batch"));
            }
        } else if message.tool_call_id.is_some() {
            return Err(Invalid("a tool result identifier has a non-tool role"));
        }
        if !calls.is_empty() || message.role == Role::Tool {
            batch.push(index);
            if pending_calls.is_empty() {
                if batch_is_pinned(&batch) {
                    pinned_rows.extend(batch.iter().copied());
                }
                batch.clear();
            }
        }
    }
    if !pending_calls.is_empty() {
        return Err(PendingResults);
    }
    Ok(pinned_rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_tool_notice_retains_the_request_at_the_original_summary_cut() {
        let mut session = Session::new("summary-cut", "model");
        session.add_message(Message::user("older request"));
        session.add_message(Message::user("current request"));
        let mut notice = Message::user("Retry the invalid call");
        notice.metadata = Some(serde_json::json!({
            "runtime_kind": INVALID_TOOL_CALLS_RUNTIME_KIND, "hidden_from_ui": true
        }));
        session.add_message(notice.clone());
        // A repeated failure has a separate durable message identity.
        let mut retry = Message::user("Retry the next invalid call");
        retry.metadata = notice.metadata.take();
        session.add_message(retry);
        let mut continuation = Message::user("Continue the same run");
        continuation.metadata = Some(serde_json::json!({"runtime_kind":"stop_hook_continuation"}));
        session.add_message(continuation);
        let cut = session.messages.len();
        session.add_message(Message::user("later request"));
        let at_cut = message_summary_archive_prefix_ids(&session, cut).unwrap();
        assert_eq!(
            at_cut,
            HashSet::from([
                session.messages[0].id.as_str(),
                session.messages[2].id.as_str()
            ])
        );
        let next = message_summary_archive_message_ids(&session).unwrap();
        assert_eq!(
            next,
            session.messages[..cut]
                .iter()
                .map(|m| m.id.as_str())
                .collect()
        );
    }
}
