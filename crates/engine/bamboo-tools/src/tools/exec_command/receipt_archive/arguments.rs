//! An opt-in, invocation-local second spool. Only the rendered historical
//! arguments can be read back, never the raw command source from execution.
use super::{Archive, ExecSessionResult, ToolError, EDGE_BYTES, MAX_ENTRIES, MIN_BYTES};
use crate::tools::exec_command::ExecCommandArgs;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

const ARGUMENT_HANDLE: &str = "receipt-args-";

/// A fresh budget per projection, traversed in transcript order. Only charge
/// validated originals, once per command. Extending the tail doesn't reprice
/// earlier calls unless the whole request reaches its compression threshold.
pub struct ArgumentPreviewBudget {
    under_pressure: bool,
    bytes: usize,
    seen: BTreeSet<u64>,
}

impl ArgumentPreviewBudget {
    // Leave a small prefix verbatim. Halve each edge at each doubling
    // (384, 192, 96 bytes), keeping a readable minimum even under pressure.
    const VERBATIM_BYTES: usize = 4096;
    const MAX_TIER: u32 = 2;

    pub fn new(under_pressure: bool) -> Self {
        Self {
            under_pressure,
            bytes: 0,
            seen: BTreeSet::new(),
        }
    }

    fn edge(&mut self, id: u64, bytes: usize) -> Option<usize> {
        if !self.seen.insert(id) {
            return None;
        }
        self.bytes = self.bytes.saturating_add(bytes);
        let tier = if self.under_pressure {
            Self::MAX_TIER
        } else {
            (self.bytes / Self::VERBATIM_BYTES).checked_ilog2()?
        };
        Some(EDGE_BYTES >> tier.min(Self::MAX_TIER))
    }
}

#[derive(Default)]
pub(crate) struct Arguments {
    delivered: BTreeMap<u64, [u8; 32]>,
    pages: Archive,
    // An accepted stream must contain this exact replacement and call ID.
    markers: BTreeMap<String, (u64, BTreeSet<[u8; 32]>)>,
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
        budget: &mut ArgumentPreviewBudget,
    ) -> Option<String> {
        let fingerprint_at_delivery = self.delivered.get(&id)?;
        // Reject duplicate or unknown keys and altered cmd/output pairs. The
        // execution binding cannot substitute bytes for a redacted message.
        let args = serde_json::from_str::<ExecCommandArgs>(original).ok()?;
        if fingerprint_at_delivery != &fingerprint(&args.cmd, output)
            || args.interactive
            || args.service
            || args.retain_output
            || args.assumption.is_some()
        {
            return None;
        }
        let mut value = serde_json::from_str::<Value>(original).ok()?;
        if !value.is_object() {
            return None;
        }
        if let Some((bound, _)) = self.markers.get(call) {
            if *bound != id || self.pages.entries.get(&id)?.log.bytes != original.as_bytes() {
                return None;
            }
        } else if self.pages.entries.contains_key(&id) {
            return None;
        }

        let edge = budget.edge(id, original.len())?;
        if !self.pages.entries.contains_key(&id) {
            self.pages.insert(id, original, false);
            let entry = self.pages.entries.get_mut(&id)?;
            entry.handle = format!("{ARGUMENT_HANDLE}{}", uuid::Uuid::new_v4().simple());
        }
        let entry = self.pages.entries.get(&id)?;
        let reader = json!({"session_id":entry.handle,"command_id":id,"output_offset":0});
        // Quote fragments as data inside one shell comment, even for heredocs.
        let cmd = &args.cmd;
        let head = json!(&cmd[..cmd.floor_char_boundary(edge)]);
        let tail = json!(&cmd[cmd.ceil_char_boundary(cmd.len() - edge)..]);
        value["cmd"] = json!(format!(
            "# Archived arguments. Head {head} ... Tail {tail}. Read exact JSON via write_stdin {reader}"
        ));
        let marker = value.to_string();
        // A speculative fit can use another tier than the accepted wire.
        // At most one digest per tier for the same immutable JSON and handle.
        self.markers
            .entry(call.to_owned())
            .or_insert_with(|| (id, BTreeSet::new()))
            .1
            .insert(Sha256::digest(&marker).into());
        Some(marker)
    }

    pub(crate) fn presented(&mut self, call: &str, text: &str) {
        let Some((id, digests)) = self.markers.get(call) else {
            return;
        };
        if !digests.contains(&<[u8; 32]>::from(Sha256::digest(text))) {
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
    fn cumulative_original_bytes_set_stable_edges_per_prefix() {
        let mut budget = ArgumentPreviewBudget::new(false);
        assert_eq!(budget.edge(1, 2048), None);
        assert_eq!(budget.edge(1, 2048), None);
        assert_eq!(budget.edge(2, 2048), Some(384));
        assert_eq!(budget.edge(3, 4096), Some(192));
        assert_eq!(budget.edge(4, 8192), Some(96));
        assert_eq!(budget.edge(5, usize::MAX), Some(96));
        assert_eq!(
            ArgumentPreviewBudget::new(true).edge(1, MIN_BYTES),
            Some(96)
        );
    }

    #[test]
    fn only_bound_commands_contribute_and_all_issued_tiers_remain_readable() {
        let mut archive = Arguments::default();
        let small = "x".repeat(1800);
        let original = json!({"cmd":small}).to_string();
        let large = format!("{}\n{}", "a".repeat(95), "🦀".repeat(1250));
        let other = json!({"cmd":large}).to_string();
        archive.remember(1, &small, "ok");
        archive.remember(2, &large, "ok");
        let mut budget = ArgumentPreviewBudget::new(false);
        assert!(archive
            .preview(2, "filtered", "b", &other, &mut budget)
            .is_none());
        assert!(archive
            .preview(1, "ok", "a", &original, &mut budget)
            .is_none());
        assert_eq!(archive.stats()["retained"], 0);
        let wide = archive.preview(2, "ok", "b", &other, &mut budget).unwrap();
        let narrow = archive
            .preview(2, "ok", "b", &other, &mut ArgumentPreviewBudget::new(true))
            .unwrap();
        assert!(wide.len() > narrow.len());
        let handle = archive.pages.entries[&2].handle.clone();
        assert!(archive.page(&handle, Some(2), 0, None).is_err());
        archive.presented("b", &narrow);
        assert_eq!(
            archive
                .page(&handle, Some(2), 0, Some(8192))
                .unwrap()
                .output,
            other
        );
        archive.presented("b", &wide);
        assert_eq!(archive.stats()["presentations"], 2);
        assert_eq!(
            archive.stats()["omitted_argument_bytes"],
            2 * other.len() - narrow.len() - wide.len()
        );
    }

    #[test]
    fn read_only_after_exact_presentation_and_only_for_original_bytes() {
        let mut archive = Arguments::default();
        let cmd = format!(
            "echo ok # {}middle{}\necho done",
            "words 界 ".repeat(150),
            "界".repeat(1000)
        );
        let original = format!("  {}\n", json!({"cmd":cmd, "yield_time_ms": 500}));
        archive.remember(7, &cmd, "ok");
        assert!(archive
            .preview(
                7,
                "redacted",
                "first",
                &original,
                &mut ArgumentPreviewBudget::new(false)
            )
            .is_none());
        assert!(archive
            .preview(
                7,
                "ok",
                "first",
                &original.replace("echo", "true"),
                &mut ArgumentPreviewBudget::new(false)
            )
            .is_none());
        let marker = archive
            .preview(
                7,
                "ok",
                "first",
                &original,
                &mut ArgumentPreviewBudget::new(false),
            )
            .unwrap();
        assert!(marker.contains("yield_time_ms"));
        assert!(!marker.contains("middle"));
        let value: Value = serde_json::from_str(&marker).unwrap();
        let rendered = value["cmd"].as_str().unwrap();
        assert!(rendered.contains("echo ok"));
        assert!(rendered.contains("echo done"));
        assert_eq!(rendered.lines().count(), 1);
        let preview = archive
            .preview(
                7,
                "ok",
                "first",
                &original,
                &mut ArgumentPreviewBudget::new(false),
            )
            .unwrap();
        assert_eq!(marker, preview);
        assert!(archive
            .preview(
                7,
                "ok",
                "second",
                &original,
                &mut ArgumentPreviewBudget::new(false)
            )
            .is_none());
        assert!(archive
            .preview(
                7,
                "ok",
                "first",
                original.trim(),
                &mut ArgumentPreviewBudget::new(false)
            )
            .is_none());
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
