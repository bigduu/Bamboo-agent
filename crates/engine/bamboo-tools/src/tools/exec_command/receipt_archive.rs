//! Invocation-local access to the exact *delivered* output of older commands.
//! No unobserved bytes, filesystem I/O, process handles, or implicit replay.
use super::{ExecSessionResult, RetainedOutputLog, ToolError};
use serde_json::{json, Value};
use std::collections::BTreeMap;

const MIN_BYTES: usize = 1536;
const EDGE_BYTES: usize = 384;
const MAX_ENTRIES: usize = 128;
const SPOOL_BYTES: usize = 1024 * 1024;
const PREFIX: &str = "receipt-";

struct Entry {
    handle: String,
    log: RetainedOutputLog,
    presentations: usize,
    omitted: usize,
}

#[derive(Default)]
pub(super) struct Archive {
    bytes: usize,
    entries: BTreeMap<u64, Entry>,
    pages: usize,
}

pub(super) fn is_handle(handle: &str) -> bool {
    handle.starts_with(PREFIX)
}

impl Archive {
    pub(super) fn available(&self) -> bool {
        !self.entries.is_empty()
    }

    pub(super) fn remember(&mut self, result: &ExecSessionResult) {
        let Some(id) = result.command_id else { return };
        if result.status != "completed"
            || result.exit_code != Some(0)
            || result.output_omitted_bytes != 0
            || result.error.is_some()
            || result.session_id.is_some()
            || result.output_log.is_some()
            || result.behavior.is_some()
            || result.verification.is_some()
            || result.assumption_check.is_some()
            || result.host_observation.is_some()
        {
            return;
        }
        self.insert(id, &result.output);
    }

    fn insert(&mut self, id: u64, text: &str) {
        // Never evict a page referenced by an earlier preview. At capacity,
        // keep delivering the remaining observations unmodified.
        if !(MIN_BYTES..=super::MAX_CAPTURE_BYTES).contains(&text.len())
            || self.bytes + text.len() > SPOOL_BYTES
            || self.entries.len() == MAX_ENTRIES
            || self.entries.contains_key(&id)
        {
            return;
        }
        let mut log = RetainedOutputLog::default();
        log.append(text.as_bytes());
        self.entries.insert(
            id,
            Entry {
                handle: format!("{PREFIX}{}", uuid::Uuid::new_v4().simple()),
                log,
                presentations: 0,
                omitted: 0,
            },
        );
        self.bytes += text.len();
    }

    pub(super) fn preview(&self, id: u64, text: &str) -> Option<Value> {
        let entry = self.entries.get(&id)?;
        // A transformed or redacted receipt never receives a handle into
        // pre-transform content. The id alone cannot authorize a log read.
        if entry.log.bytes != text.as_bytes() {
            return None;
        }
        let head = text.floor_char_boundary(EDGE_BYTES);
        let tail = text.ceil_char_boundary(text.len() - EDGE_BYTES);
        Some(json!({
            "output":format!("{}\n[…]\n{}", &text[..head], &text[tail..]),
            "context_preview":{
                "omitted_bytes": tail - head,
                "read":"Earlier receipt only. Use write_stdin with output_log.session_id, command_id and output_offset=0 for the delivered text. Do not rerun."
            },
            "output_log":entry.log.range(&entry.handle, None)
        }))
    }

    // Called only for the final request after stream bootstrap. Budget
    // projections by themselves cannot issue an authorized read handle.
    pub(super) fn presented(&mut self, receipt: &Value) {
        let Some(entry) = receipt["command_id"]
            .as_u64()
            .and_then(|id| self.entries.get_mut(&id))
        else {
            return;
        };
        if receipt["output_log"]["session_id"].as_str() != Some(&entry.handle) {
            return;
        }
        let Some(omitted) = receipt["context_preview"]["omitted_bytes"]
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .filter(|n| *n <= entry.log.bytes.len())
        else {
            return;
        };
        entry.presentations = entry.presentations.saturating_add(1);
        entry.omitted = entry.omitted.saturating_add(omitted);
    }

    pub(super) fn stats(&self) -> Value {
        let shown = self.entries.values().filter(|e| e.presentations > 0);
        json!({"retained":self.entries.len(),"retained_bytes":self.bytes,
            "previewed":shown.clone().count(),"presentations":shown.clone().fold(0usize,|n,e|n.saturating_add(e.presentations)),
            "omitted_output_bytes":shown.fold(0usize,|n,e|n.saturating_add(e.omitted)),"page_reads":self.pages})
    }

    pub(super) fn page(
        &mut self,
        handle: &str,
        command: Option<u64>,
        offset: u64,
        limit: Option<usize>,
    ) -> Result<ExecSessionResult, ToolError> {
        let entry = command
            .and_then(|id| self.entries.get(&id))
            .filter(|entry| entry.presentations > 0 && entry.handle == handle)
            .ok_or_else(missing)?;
        let output = entry.log.read(offset, limit)?;
        let next = offset + output.len() as u64;
        self.pages = self.pages.saturating_add(1);
        Ok(ExecSessionResult {
            behavior: None,
            assumption_check: None,
            assumption_request: None,
            verification: None,
            host_measurements: None,
            candidate_update: None,
            host_observation: None,
            session_id: None,
            command_id: command,
            status: "completed",
            exit_code: Some(0),
            output,
            output_omitted_bytes: 0,
            error: None,
            polling: None,
            output_log: Some(entry.log.range(handle, Some(next))),
        })
    }
}

pub(super) fn missing() -> ToolError {
    ToolError::InvalidArguments("Receipt unavailable. Use the original output_log.session_id and command_id in the same invocation.".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn archive_never_evicts_a_published_page_or_reveals_transformed_content() {
        let mut archive = Archive::default();
        let text = "a漢".repeat(4096);
        for i in 1..=200 {
            archive.insert(i, &text);
        }
        assert_eq!(archive.bytes, SPOOL_BYTES);
        assert!(archive.preview(200, &text).is_none());
        assert!(archive.preview(1, "redacted").is_none());
        let p = archive.preview(1, &text).unwrap();
        let handle = p["output_log"]["session_id"].as_str().unwrap();
        assert!(archive.page(handle, Some(1), 0, None).is_err());
        archive.presented(&p);
        assert!(archive.page(handle, Some(1), 0, None).is_err());
        let mut shown = p.clone();
        shown["command_id"] = json!(1);
        archive.presented(&shown);
        assert_eq!(archive.stats()["previewed"], 1);
        assert!(archive.page(handle, Some(2), 0, None).is_err());
        assert!(archive.page(handle, None, 0, None).is_err());
        assert!(archive.page(handle, Some(1), 2, None).is_err());
        assert_eq!(
            archive.page(handle, Some(1), 0, Some(8192)).unwrap().output,
            text
        );
    }
}
