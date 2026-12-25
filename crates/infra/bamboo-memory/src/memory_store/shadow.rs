//! Read-only replay over one authoritative, saved Root transcript.
use bamboo_domain::{
    is_matching_session_message, is_new_user_request, Message, MessagePhase, Role, Session,
    SessionConversationFence, SessionKind, SessionMessageBody, SessionMessageEnvelope,
    SessionMessageId,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    io,
};

// Tool-heavy conversations can have hundreds of rows per exchange. Bound
// row bookkeeping separately from the full serialized transcript. Never
// truncate to a suffix: earlier rows may conflict with a later tool receipt.
const MAX_MESSAGES: usize = 2048;
const MAX_TEXT_BYTES: usize = 64 * 1024;
const MAX_TRANSCRIPT_BYTES: usize = 5 * 1024 * 1024;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Counts {
    pub evaluated: usize,
    pub errors: usize,
    pub shadow_errors: usize,
    pub regressions: usize,
    pub abstained: usize,
}

impl Counts {
    fn record(&mut self, result: Option<(bool, bool)>) {
        let Some((correct, shadow_correct)) = result else {
            self.abstained += 1;
            return;
        };
        self.evaluated += 1;
        self.errors += usize::from(!correct);
        self.shadow_errors += usize::from(!shadow_correct);
        self.regressions += usize::from(correct && !shadow_correct);
    }
}

// Keep the candidate (potentially borrowing private chat text) off the wire.
pub struct Report<T> {
    pub candidate: T,
    /// Original request index of the first turn in the latest training pair.
    pub correction_start: usize,
    pub before: Counts,
    pub after: Counts,
    pub revision: String,
}

/// Private transcript references for a trusted host. Never serialize these rows.
pub struct Snapshot<'a> {
    pub revision: String,
    pub turns: Vec<Turn<'a>>,
}

/// A human request through its completed final reply, in original [start, end)
/// coordinates. Only contiguous turns (`first.end == second.start`) are adjacent.
pub struct Turn<'a> {
    pub request: &'a Message,
    pub reply: &'a Message,
    /// Complete tool batches between request and reply. Outputs are untrusted.
    pub steps: &'a [Message],
    pub start: usize,
    pub end: usize,
}

/// Parse an authoritative, committed transcript after host permission and scope
/// checks. A skipped row always leaves a gap, including an interrupted batch.
pub fn exchanges(session: &Session) -> Option<Snapshot<'_>> {
    let revision = revision(session)?;
    let rows = &session.messages;
    // One declaration and one receipt per ID across the entire snapshot.
    // Even an excluded row can make a later reference ambiguous.
    let mut uses = HashMap::new();
    for row in rows {
        for call in row.tool_calls.iter().flatten() {
            *uses.entry(call.id.as_str()).or_default() += 1;
        }
        if let Some(id) = row.tool_call_id.as_deref() {
            *uses.entry(id).or_default() += 1;
        }
    }
    let mut turns = Vec::new();
    for (start, request) in rows.iter().enumerate() {
        if !human_request(request, &session.id) || start > 0 && rows[start - 1].role == Role::User {
            continue;
        }
        let following = &rows[start + 1..];
        let len = following
            .iter()
            .take_while(|m| matches!(m.role, Role::Assistant | Role::Tool))
            .count();
        let Some((reply, steps)) = following[..len].split_last() else {
            continue;
        };
        if reply.has_only_final_reply_turn_stats()
            && plain_text(reply)
            && complete_batches(steps, &uses)
        {
            turns.push(Turn {
                request,
                reply,
                steps,
                start,
                end: start + 1 + len,
            });
        }
    }
    Some(Snapshot { revision, turns })
}

fn complete_batches(mut steps: &[Message], uses: &HashMap<&str, usize>) -> bool {
    while let Some((assistant, rest)) = steps.split_first() {
        let Some(calls) = assistant.tool_calls.as_deref() else {
            return false;
        };
        if assistant.role != Role::Assistant
            || assistant.phase != Some(MessagePhase::Commentary)
            || !uncompressed_text(assistant)
            || assistant.metadata.is_some()
            || assistant.tool_call_id.is_some()
            || assistant.tool_success.is_some()
            || calls.is_empty()
            || calls.len() > rest.len()
        {
            return false;
        }
        // The runner persists parallel results in declaration order.
        let (results, remaining) = rest.split_at(calls.len());
        for (call, result) in calls.iter().zip(results) {
            if uses.get(call.id.as_str()) != Some(&2)
                || SessionMessageId::parse(&call.id).is_err()
                || call.tool_type != "function"
                || call.function.name.trim().is_empty()
                || !serde_json::from_str::<serde_json::Value>(&call.function.arguments)
                    .is_ok_and(|v| v.is_object())
                || result.tool_call_id.as_ref() != Some(&call.id)
                || !native_result(result, &call.function.name)
            {
                return false;
            }
        }
        steps = remaining;
    }
    true
}

// Match per_call's persisted lifecycle fields exactly. Both successful and
// failed dispatches are complete. Never interpret the text of a tool result.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Lifecycle<'a> {
    tool_name: &'a str,
    #[serde(rename = "elapsed_ms")]
    _elapsed_ms: u64,
    is_mutating: bool,
    auto_approved: bool,
    success: bool,
}

fn native_result(row: &Message, name: &str) -> bool {
    let Some(metadata) = row.metadata.as_ref().filter(|value| value.is_object()) else {
        return false;
    };
    let Ok(fields) = Lifecycle::deserialize(metadata) else {
        return false;
    };
    row.role == Role::Tool
        && uncompressed_text(row)
        && row.phase.is_none()
        && row.reasoning.is_none()
        && row.reasoning_signature.is_none()
        && row.tool_calls.is_none()
        && fields.tool_name == name
        && fields.auto_approved != fields.is_mutating
        && row.tool_success == Some(fields.success)
}

/// The host supplies a committed snapshot and owns permission and scope checks.
/// Only eligible non-training turns reach replay. An abstention is recorded
/// separately and never increases the denominator for either error count.
pub fn analyze<'a, T>(
    session: &'a Session,
    identify: impl Fn(&'a str, &'a str, &'a str, &'a str) -> Option<T>,
    replay: impl Fn(&str, &str) -> Option<(bool, bool)>,
) -> Option<Report<T>> {
    let Snapshot { revision, turns } = exchanges(session)?;
    let mut training = [false; MAX_MESSAGES];
    let mut latest = None;

    for pair in turns.windows(2) {
        let (first, second) = (&pair[0], &pair[1]);
        if first.end == second.start {
            if let Some(candidate) = identify(
                &first.request.content,
                &first.reply.content,
                &second.request.content,
                &second.reply.content,
            ) {
                training[first.start] = true;
                training[second.start] = true;
                latest = Some((first.start, candidate));
            }
        }
    }
    let (split, candidate) = latest?;
    let mut before = Counts::default();
    let mut after = Counts::default();
    for turn in turns {
        if !training[turn.start] {
            let counts = if turn.start < split {
                &mut before
            } else {
                &mut after
            };
            counts.record(replay(&turn.request.content, &turn.reply.content));
        }
    }
    Some(Report {
        candidate,
        correction_start: split,
        before,
        after,
        revision,
    })
}

fn uncompressed_text(row: &Message) -> bool {
    !row.compressed
        && row.compressed_by_event_id.is_none()
        && row.compression_level == 0
        && row.content_parts.is_none()
        && row.image_ocr.is_none()
}

fn plain_text(row: &Message) -> bool {
    uncompressed_text(row)
        && row.tool_calls.is_none()
        && row.tool_call_id.is_none()
        && row.tool_success.is_none()
        && !row.content.trim().is_empty()
}

fn human_request(row: &Message, session_id: &str) -> bool {
    if !is_new_user_request(row)
        || !plain_text(row)
        || row.phase.is_some()
        || row.reasoning.is_some()
        || row.reasoning_signature.is_some()
    {
        return false;
    }
    // Direct chat persists bare text. Inbox delivery can also present peers
    // and runtime events as User, so verify the complete native marker.
    let Some(metadata) = &row.metadata else {
        return true;
    };
    if !metadata.as_object().is_some_and(|fields| fields.len() == 1) {
        return false;
    }
    let Some(proof) = metadata.get("session_message") else {
        return false;
    };
    let Ok(input) = SessionMessageEnvelope::deserialize(proof) else {
        return false;
    };
    let content = match &input.body {
        SessionMessageBody::Content(content) => Some(content),
        SessionMessageBody::RuntimeInstruction(body)
            if matches!(input.root_chat_prompt(), Ok(Some(_))) =>
        {
            body.content.as_ref()
        }
        _ => None,
    };
    input.is_human_interactive_input()
        && !input.is_guidance()
        && input.in_reply_to.is_none()
        && input.thread_id.is_none()
        && input.target_session_id == session_id
        && input.created_at == row.created_at
        && content.is_some_and(|c| c.parts.is_empty() && c.text == row.content)
        && is_matching_session_message(row, &input)
}

// Bound even the unscored fields (tool payloads, attachments and metadata)
// before parsing input envelopes. Never retain a second transcript buffer.
struct Fingerprint {
    remaining: usize,
    digest: Sha256,
}

impl io::Write for Fingerprint {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.remaining = self
            .remaining
            .checked_sub(bytes.len())
            .ok_or(io::ErrorKind::InvalidData)?;
        self.digest.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn revision(session: &Session) -> Option<String> {
    if !(2..=MAX_MESSAGES).contains(&session.messages.len())
        || session.kind != SessionKind::Root
        || !session.authority_identity.is_ordinary()
        || session.id == bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID
        || session.id.trim().is_empty()
        || session.root_session_id != session.id
        || session.parent_session_id.is_some()
        || session.parent_created_at.is_some()
        || session.spawn_depth != 0
        || session.supervisor_management.is_some()
        || session.is_project_manager_session()
        || session.root_final_message_candidate.is_some()
        || [
            "created_by_schedule_id",
            "session.origin.v1",
            bamboo_domain::CONNECT_SESSION_ORIGIN_KEY,
            bamboo_domain::TICKET_DISPATCH_KEY,
            bamboo_domain::PACED_LOOP_METADATA_KEY,
        ]
        .iter()
        .any(|key| session.metadata.contains_key(*key))
    {
        return None;
    }
    let mut seen = HashSet::new();
    for row in &session.messages {
        if row.content.len() > MAX_TEXT_BYTES
            || row.id.len() > 256
            || SessionMessageId::parse(&row.id).is_err()
            || !seen.insert(&row.id)
        {
            return None;
        }
    }
    let mut fingerprint = Fingerprint {
        remaining: MAX_TRANSCRIPT_BYTES,
        digest: Sha256::new(),
    };
    serde_json::to_writer(
        &mut fingerprint,
        &(
            "shadow-v1",
            &session.id,
            SessionConversationFence::capture(session).ok()?,
            session.project_id_meta(),
            &session.messages,
        ),
    )
    .ok()?;
    Some(format!("{:x}", fingerprint.digest.finalize()))
}

#[cfg(test)]
mod tests;
