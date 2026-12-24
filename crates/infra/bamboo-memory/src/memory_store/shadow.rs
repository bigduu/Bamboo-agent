//! Read-only replay over one authoritative, saved Root transcript.
use bamboo_domain::{
    is_matching_session_message, is_new_user_request, Message, Role, Session,
    SessionConversationFence, SessionKind, SessionMessageBody, SessionMessageEnvelope,
    SessionMessageId,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, io};

const MAX_MESSAGES: usize = 256;
const MAX_TEXT_BYTES: usize = 64 * 1024;
const MAX_TRANSCRIPT_BYTES: usize = 4 * 1024 * 1024;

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
    pub before: Counts,
    pub after: Counts,
    pub revision: String,
}

/// The host supplies a committed snapshot and owns permission and scope checks.
/// Only eligible non-training turns reach replay. An abstention is recorded
/// separately and never increases the denominator for either error count.
pub fn analyze<'a, T>(
    session: &'a Session,
    identify: impl Fn(&'a str, &'a str, &'a str, &'a str) -> Option<T>,
    replay: impl Fn(&str, &str) -> Option<(bool, bool)>,
) -> Option<Report<T>> {
    let revision = revision(session)?;
    let rows = &session.messages;
    let mut training = [false; MAX_MESSAGES];
    let mut latest = None;
    let mut turns = Vec::new();
    for (index, pair) in rows.windows(2).enumerate() {
        let (user, reply) = (&pair[0], &pair[1]);
        // Multiple consecutive inputs or replies make attribution ambiguous.
        if index > 0 && rows[index - 1].role == Role::User
            || rows
                .get(index + 2)
                .is_some_and(|row| matches!(row.role, Role::Assistant | Role::Tool))
            || !reply.has_only_final_reply_turn_stats()
            || !plain_text(reply)
            || !human_request(user, &session.id)
        {
            continue;
        }
        turns.push((index, user.content.as_str(), reply.content.as_str()));
    }

    // Keep original offsets. Even one skipped message breaks adjacency.
    for pair in turns.windows(2) {
        let (i, request, original) = pair[0];
        let (j, correction, repaired) = pair[1];
        if j == i + 2 {
            if let Some(candidate) = identify(request, original, correction, repaired) {
                training[i] = true;
                training[j] = true;
                latest = Some((i, candidate));
            }
        }
    }
    let (split, candidate) = latest?;
    let mut before = Counts::default();
    let mut after = Counts::default();
    for (index, request, reply) in turns {
        if !training[index] {
            let counts = if index < split {
                &mut before
            } else {
                &mut after
            };
            counts.record(replay(request, reply));
        }
    }
    Some(Report {
        candidate,
        before,
        after,
        revision,
    })
}

fn plain_text(row: &Message) -> bool {
    !row.compressed
        && row.compressed_by_event_id.is_none()
        && row.compression_level == 0
        && row.tool_calls.is_none()
        && row.tool_call_id.is_none()
        && row.tool_success.is_none()
        && row.content_parts.is_none()
        && row.image_ocr.is_none()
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
    if !(4..=MAX_MESSAGES).contains(&session.messages.len())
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
