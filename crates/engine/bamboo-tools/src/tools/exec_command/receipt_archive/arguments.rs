//! An opt-in, invocation-local second spool. Only the rendered historical
//! arguments can be read back, never the raw command source from execution.
use super::{Archive, ExecSessionResult, ToolError, MAX_ENTRIES, MIN_BYTES};
use crate::tools::exec_command::ExecCommandArgs;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const ARGUMENT_HANDLE: &str = "receipt-args-";

#[derive(Default)]
pub(crate) struct Arguments {
    delivered: BTreeMap<u64, [u8; 32]>,
    pages: Archive,
    // An accepted stream must contain this exact replacement and call ID.
    markers: BTreeMap<String, (u64, [u8; 32])>,
}

fn fingerprint(cmd: &str, output: &str) -> [u8; 32] {
    Sha256::new()
        .chain_update((cmd.len() as u64).to_le_bytes())
        .chain_update(cmd)
        .chain_update(output)
        .finalize()
        .into()
}

impl Arguments {
    pub(crate) fn available(&self) -> bool {
        !self.delivered.is_empty()
    }

    pub(crate) fn remember(&mut self, id: u64, cmd: &str, output: &str) {
        if cmd.len() >= MIN_BYTES && self.delivered.len() < MAX_ENTRIES {
            self.delivered
                .entry(id)
                .or_insert_with(|| fingerprint(cmd, output));
        }
    }

    pub(crate) fn preview(
        &mut self,
        id: u64,
        output: &str,
        call: &str,
        original: &str,
    ) -> Option<String> {
        let fingerprint_at_delivery = self.delivered.get(&id)?;
        // Reject duplicate or unknown keys and altered cmd/output pairs. The
        // execution binding cannot substitute bytes for a redacted message.
        let args = serde_json::from_str::<ExecCommandArgs>(original).ok()?;
        if fingerprint_at_delivery != &fingerprint(&args.cmd, output)
            || args.interactive
            || args.service
            || args.retain_output
            || args.acceptance.is_some()
            || matches!(
                args.assumption,
                Some(crate::tools::exec_command::assumption::Decision::Predict(_))
            )
        {
            return None;
        }
        let mut value = serde_json::from_str::<Value>(original).ok()?;
        if !value.is_object() {
            return None;
        }
        if let Some((bound, _)) = self.markers.get(call) {
            if *bound != id {
                return None;
            }
        } else {
            if self.pages.entries.contains_key(&id) {
                return None;
            }
            self.pages.insert(id, original, false);
            let entry = self.pages.entries.get_mut(&id)?;
            entry.handle = format!("{ARGUMENT_HANDLE}{}", uuid::Uuid::new_v4().simple());
        }
        let entry = self.pages.entries.get(&id)?;
        if entry.log.bytes != original.as_bytes() {
            return None;
        }
        let reader = json!({"session_id":entry.handle,"command_id":id,"output_offset":0});
        value["cmd"] = json!(format!(
            "# Archived arguments. Read exact JSON via write_stdin {reader}"
        ));
        let marker = value.to_string();
        self.markers
            .entry(call.to_owned())
            .or_insert_with(|| (id, Sha256::digest(&marker).into()));
        Some(marker)
    }

    pub(crate) fn presented(&mut self, call: &str, text: &str) {
        let Some((id, digest)) = self.markers.get(call) else {
            return;
        };
        if digest != &<[u8; 32]>::from(Sha256::digest(text)) {
            return;
        }
        if let Some(entry) = self.pages.entries.get_mut(id) {
            entry.presentations = entry.presentations.saturating_add(1);
            entry.omitted = entry
                .omitted
                .saturating_add(entry.log.bytes.len().saturating_sub(text.len()));
        }
    }

    pub(crate) fn stats(&self) -> Value {
        let mut stats = self.pages.stats();
        stats["omitted_argument_bytes"] = stats
            .as_object_mut()
            .unwrap()
            .remove("omitted_output_bytes")
            .unwrap();
        stats
    }

    pub(crate) fn is_handle(handle: &str) -> bool {
        handle.starts_with(ARGUMENT_HANDLE)
    }

    pub(crate) fn page(
        &mut self,
        handle: &str,
        id: Option<u64>,
        offset: u64,
        limit: Option<usize>,
    ) -> Result<ExecSessionResult, ToolError> {
        self.pages.page(handle, id, offset, limit)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_only_after_exact_presentation_and_only_for_original_bytes() {
        let mut archive = Arguments::default();
        let cmd = format!("echo ok # {}", "words 界 ".repeat(300));
        let original = format!("  {}\n", json!({"cmd":cmd, "yield_time_ms": 500}));
        archive.remember(7, &cmd, "ok");
        assert!(archive.preview(7, "redacted", "first", &original).is_none());
        assert!(archive
            .preview(7, "ok", "first", &original.replace("echo", "true"))
            .is_none());
        let marker = archive.preview(7, "ok", "first", &original).unwrap();
        assert!(marker.contains("yield_time_ms"));
        assert!(!marker.contains("words"));
        let preview = archive.preview(7, "ok", "first", &original).unwrap();
        assert_eq!(marker, preview);
        assert!(archive.preview(7, "ok", "second", &original).is_none());
        assert!(archive.preview(7, "ok", "first", original.trim()).is_none());
        let handle = archive.pages.entries[&7].handle.clone();
        assert!(Arguments::is_handle(&handle));
        archive.presented("other", &marker);
        archive.presented("first", &format!("{marker} "));
        assert!(archive.page(&handle, Some(7), 0, None).is_err());
        archive.presented("first", &marker);
        assert!(archive.page(&handle, Some(8), 0, None).is_err());
        assert!(archive.page(&handle, None, 0, None).is_err());
        assert!(archive
            .page("receipt-args-other", Some(7), 0, None)
            .is_err());
        assert_eq!(
            archive
                .page(&handle, Some(7), 0, Some(5000))
                .unwrap()
                .output,
            original
        );
        let stats = archive.stats();
        assert_eq!(stats["page_reads"], 1);
        assert_eq!(stats["presentations"], 1);
        assert_eq!(
            stats["omitted_argument_bytes"],
            original.len() - marker.len()
        );
    }
}
