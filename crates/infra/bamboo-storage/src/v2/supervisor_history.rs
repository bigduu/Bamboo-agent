//! Reuse only the decoded prefix of a large personal Supervisor transcript.
//! Main, both committed logs, runtime and authority still come from the current
//! read. No cached Session can be used to make an admission or write decision.

use super::{cold_main, compact_main, history_log};
use bamboo_domain::{Message, Session};
use std::{
    io,
    path::Path,
    sync::{Arc, Mutex},
};
use uuid::Uuid;

// A single slot per store. Bound the encoded text, fixed-size Message
// allocations and nested collections independently (especially JSON metadata).
const MIN_BYTES: usize = 256 * 1024;
const MAX_BYTES: usize = 16 * 1024 * 1024;
const MAX_MESSAGES: usize = 16 * 1024;
const MAX_ITEMS: usize = 64 * 1024;

#[derive(Default, Clone)]
pub(super) struct History(Arc<Mutex<Option<Arc<Prefix>>>>);

impl std::fmt::Debug for History {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Store diagnostics must never include transcript bytes or messages.
        f.debug_struct("History").finish_non_exhaustive()
    }
}

struct Prefix {
    generation: Uuid,
    // The complete array except for its closing bracket.
    bytes: Box<[u8]>,
    messages: Box<[Message]>,
}

// Compare as we serialize, so a legacy row can stop the comparison early
// and serialization never allocates a second, potentially much larger array.
struct Exact<'a>(&'a [u8]);

impl io::Write for Exact<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .strip_prefix(bytes)
            .ok_or(io::ErrorKind::InvalidData)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn nested_items(value: &serde_json::Value) -> usize {
    use serde_json::Value;
    match value {
        Value::Array(items) => items.len() + items.iter().map(nested_items).sum::<usize>(),
        Value::Object(items) => items.len() + items.values().map(nested_items).sum::<usize>(),
        _ => 0,
    }
}

fn items(message: &Message) -> usize {
    message.tool_calls.as_deref().unwrap_or_default().len()
        + message.content_parts.as_deref().unwrap_or_default().len()
        + message
            .image_ocr
            .iter()
            .flatten()
            .map(|ocr| 1 + ocr.lines.len())
            .sum::<usize>()
        + message.metadata.as_ref().map_or(0, nested_items)
}

impl Prefix {
    fn capture(generation: Uuid, array: &[u8], messages: &[Message]) -> Option<Self> {
        if !(MIN_BYTES..=MAX_BYTES).contains(&array.len())
            || messages.is_empty()
            || messages.len() > MAX_MESSAGES
            || messages.iter().map(items).sum::<usize>() > MAX_ITEMS
        {
            return None;
        }
        // Only reuse a canonical typed round trip. Legacy rows can synthesize
        // a new id or timestamp on every decode and must keep doing so.
        let mut expected = Exact(array);
        serde_json::to_writer(&mut expected, messages).ok()?;
        if !expected.0.is_empty() {
            return None;
        }
        Some(Self {
            generation,
            bytes: array[..array.len() - 1].into(),
            messages: messages.into(),
        })
    }

    fn skip(&self, generation: Uuid, array: &[u8]) -> Option<usize> {
        if self.generation != generation {
            return None;
        }
        match array.strip_prefix(self.bytes.as_ref())? {
            b"]" => Some(self.bytes.len() - 1),
            [b',', b'{', ..] => Some(self.bytes.len()),
            _ => None,
        }
    }
}

pub(super) fn parse_session(bytes: &[u8]) -> io::Result<Session> {
    let raw = std::str::from_utf8(bytes).map_err(crate::invalid_data)?;
    serde_json::from_str(raw)
        .map_err(|error| io::Error::other(format!("invalid session.json: {error}")))
}

// Admission keeps its own redacted parse error. Every caller still goes
// through the same Main validation and history integrity checks.
type Parse = fn(&[u8]) -> io::Result<Session>;

impl History {
    pub(super) async fn read(&self, path: &Path, parse: Parse) -> io::Result<Session> {
        self.read_mapped(path, parse, std::convert::identity).await
    }

    // Full saves distinguish a missing/unreadable file from an invalid
    // authority or malformed Session. Only translate file errors here.
    pub(super) async fn read_mapped(
        &self,
        path: &Path,
        parse: Parse,
        file_error: fn(io::Error) -> io::Error,
    ) -> io::Result<Session> {
        let path = path.to_owned();
        let history = self.clone();
        tokio::task::spawn_blocking(move || {
            tracing::trace!(target: "bamboo_storage::v2::cold_main", "Reading complete Session Main");
            let manifest = cold_main::read_plain(&path, usize::MAX).map_err(file_error)?;
            let snapshot = history_log::hydrate_snapshot(&path, manifest, usize::MAX)
                .map_err(file_error)?;
            history.decode(snapshot, parse)
        })
        .await?
    }

    fn decode(&self, snapshot: history_log::Hydrated, parse: Parse) -> io::Result<Session> {
        let decode = |bytes: &[u8]| {
            compact_main::validate_full_main(bytes)?;
            parse(bytes)
        };
        let history_log::Hydrated {
            mut bytes,
            messages,
            manifest,
        } = snapshot;
        drop(manifest);
        let Some((generation, range)) = messages else {
            return decode(&bytes);
        };
        // Only one reader builds a prefix. Concurrent readers never wait for
        // another decode and never publish an entry from a competing build.
        let Ok(mut slot) = self.0.try_lock() else {
            return decode(&bytes);
        };
        let array = &bytes[range.clone()];
        if let Some(prefix) = slot.as_ref() {
            // Amortize refresh as a transcript grows. Beyond the budget
            // keep reusing the old prefix and decode all remaining rows.
            let refresh = array.len() <= MAX_BYTES
                && array.len()
                    > prefix.bytes.len() + prefix.bytes.len().clamp(MIN_BYTES, 1024 * 1024);
            if let Some(skip) = prefix.skip(generation, array).filter(|_| !refresh) {
                let prefix = Arc::clone(prefix);
                drop(slot);
                // Keep the opening bracket and all new rows. Validate the
                // entire remaining document, including the provider transcript.
                let start = range.start + 1;
                bytes.copy_within(start + skip.., start);
                bytes.truncate(bytes.len() - skip);
                let mut session = decode(&bytes)?;
                let mut messages =
                    Vec::with_capacity(prefix.messages.len() + session.messages.len());
                messages.extend_from_slice(&prefix.messages);
                messages.append(&mut session.messages);
                session.messages = messages;
                tracing::debug!(target: "bamboo.history_decode", reused = prefix.messages.len(),
                    "Reused decoded Supervisor messages after byte comparison");
                return Ok(session);
            }
        }
        let session = decode(&bytes)?;
        *slot = if session.supervisor_incarnation_id().is_some() {
            Prefix::capture(generation, array, &session.messages).map(Arc::new)
        } else {
            None
        };
        Ok(session)
    }
}

#[cfg(test)]
mod tests;
