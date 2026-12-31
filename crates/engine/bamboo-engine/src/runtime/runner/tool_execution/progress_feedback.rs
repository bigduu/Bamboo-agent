//! Request-only model advice from the current run's execution evidence.

use serde_json::{json, Value};

use super::per_call::{ShellAccountingOutcome, ToolExecutionOutcome};

/// One checkpoint per milestone, independent of tool fan-out and wall time.
/// Filesystem writes are explicit. A shell can both build and check an artifact
/// in opaque ways, so ask for a decision without guessing at paths or success.
#[derive(Debug, Clone, Default)]
pub(super) struct DeliveryProgress {
    completed_batches: usize,
    awaiting_follow_up: bool,
    last_checkpoint: usize,
    batch: DeliveryBatch,
}

#[derive(Debug, Clone, Default)]
struct DeliveryBatch {
    wrote: bool,
    read: bool,
    command_completed: bool,
}

impl DeliveryProgress {
    pub(super) fn observe(
        &mut self,
        outcome: &ToolExecutionOutcome,
        shell: &ShellAccountingOutcome,
    ) {
        let Some(tool) = &outcome.portable_tool else {
            return;
        };
        if !outcome.post_tool_hook_eligible
            || outcome.rejected_before_dispatch
            || outcome.managed_running_violation
            || outcome.needs_human.is_some()
            || !outcome.result.as_ref().is_ok_and(|result| {
                result.success
                    && result.display_preference.as_deref() != Some("request_permissions")
            })
        {
            return;
        }
        match tool.execution_name() {
            "Write" | "Edit" | "apply_patch" => self.batch.wrote = true,
            "Read" => self.batch.read = true,
            "exec_command" | "write_stdin"
                if matches!(shell, ShellAccountingOutcome::Terminal(Some(0))) =>
            {
                self.batch.command_completed = true;
            }
            _ => {}
        }
    }

    pub(super) fn finish_round(&mut self, eligible: bool) -> Option<String> {
        let batch = std::mem::take(&mut self.batch);
        if !eligible {
            *self = Self::default();
            return None;
        }
        // The first readback or command after a write is a useful early
        // decision point. The two operations need not concern the same file.
        let follow_up = self.awaiting_follow_up && (batch.read || batch.command_completed);
        self.awaiting_follow_up = batch.wrote || (self.awaiting_follow_up && !follow_up);
        if !batch.wrote && !batch.command_completed && !follow_up {
            return None;
        }
        self.completed_batches = self.completed_batches.saturating_add(1);
        let count = self.completed_batches;
        // Allow a first check on a short write-and-verify workflow. Space
        // subsequent reminders exponentially, even for changing commands.
        let interval = self.last_checkpoint.max(4);
        if count - self.last_checkpoint < interval && !(follow_up && self.last_checkpoint == 0) {
            return None;
        }
        self.last_checkpoint = count;
        Some(format!(
            "[Runtime delivery checkpoint] {count} rounds with completed commands or file work. \
             If a local artifact is requested and writing it now is authorized, check whether \
             a verified candidate still exists only in scratch space. Put it at the requested \
             destination before more experiments. Preserve the working result while testing \
             alternatives. Confirm the delivered version meets the requirements, then finish. \
             Respect read-only, timing and approval constraints. This grants no permission."
        ))
    }
}

const QUIET_COMMAND_ADVISORY_PREFIX: &str = "[runtime_progress_feedback_v1]\n";
const MAX_ID_CHARS: usize = 128;

#[derive(Debug, Clone)]
pub(super) struct QuietCommandEvidence {
    pub session_id: String,
    pub tool_call_id: String,
    pub elapsed_ms: u64,
    pub output_idle_ms: u64,
    pub consecutive_empty_readouts: u64,
}

pub(super) fn render_quiet_command_advisory(facts: QuietCommandEvidence) -> String {
    let (session_id, session_shortened) = bounded_id(&facts.session_id);
    let (tool_call_id, call_shortened) = bounded_id(&facts.tool_call_id);
    ascii_json_packet(json!({
        "schema": "runtime_progress_feedback_v1",
        "source": "runtime",
        "reason": "quiet_command",
        "evidence": {
            "session_id": session_id,
            "tool_call_id": tool_call_id,
            "elapsed_ms": facts.elapsed_ms,
            "output_idle_ms": facts.output_idle_ms,
            "consecutive_empty_readouts": facts.consecutive_empty_readouts,
            "last_status": "running",
            "output_bytes": 0,
            "exit_observed": false,
            "identifiers_shortened": session_shortened || call_shortened,
        },
        "guidance": "Repeated polls returned no new output. Consider waiting for a useful \
                     change, checking another progress signal, or trying a different \
                     approach. Use the exact session ID from the tool result when \
                     collecting the exit status. Silence alone does not establish an exit.",
    }))
}

fn bounded_id(id: &str) -> (String, bool) {
    let mut chars = id.chars();
    let bounded = chars.by_ref().take(MAX_ID_CHARS).collect();
    (bounded, chars.next().is_some())
}

// Escaping non-ASCII scalars preserves the packet's wire representation.
fn ascii_json_packet(value: Value) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let rendered = value.to_string();
    let mut packet = String::from(QUIET_COMMAND_ADVISORY_PREFIX);
    for ch in rendered.chars() {
        if ch.is_ascii() {
            packet.push(ch);
        } else {
            let mut units = [0; 2];
            for &unit in ch.encode_utf16(&mut units).iter() {
                packet.push_str("\\u");
                for shift in [12, 8, 4, 0] {
                    packet.push(char::from(HEX[usize::from((unit >> shift) & 0xf)]));
                }
            }
        }
    }
    packet
}

#[cfg(test)]
mod tests {
    use super::super::per_call::{shell_accounting_outcome, PortableToolExecution};
    use super::*;
    use bamboo_agent_core::tools::ToolResult;

    fn result(name: &str, value: Value) -> ToolExecutionOutcome {
        ToolExecutionOutcome {
            portable_tool: Some(PortableToolExecution::selected_identity_fixture(name)),
            result: Ok(ToolResult::text(true, value.to_string())),
            rejected_before_dispatch: false,
            post_tool_hook_eligible: true,
            ..ToolExecutionOutcome::rejected_before_dispatch(String::new())
        }
    }

    fn observe(progress: &mut DeliveryProgress, outcome: &ToolExecutionOutcome) {
        progress.observe(outcome, &shell_accounting_outcome(outcome, None));
    }

    #[test]
    fn delivery_follows_confirmed_work_once_per_batch_and_resets_when_ineligible() {
        let mut progress = DeliveryProgress::default();
        let write = result("Write", json!({"path":"private-user-path"}));
        let read = result("Read", json!("private file content"));
        for _ in 0..8 {
            observe(&mut progress, &write);
        }
        assert!(progress.finish_round(true).is_none());
        observe(&mut progress, &read);
        let hint = progress.finish_round(true).unwrap();
        assert!(hint.contains("2 rounds"));
        assert!(hint.contains("authorized"));
        assert!(!hint.contains("private"));
        assert!(progress.finish_round(true).is_none());
        observe(&mut progress, &write);
        assert!(progress.finish_round(false).is_none());
        observe(&mut progress, &read);
        assert!(progress.finish_round(true).is_none());
        assert_eq!(progress.completed_batches, 0);
    }

    #[test]
    fn delivery_ignores_running_failed_denied_and_unrelated_calls() {
        let mut progress = DeliveryProgress::default();
        let completed = json!({"status":"completed","exit_code":0});
        let mut permission = result("Write", json!({}));
        permission.result.as_mut().unwrap().display_preference = Some("request_permissions".into());
        let mut denied = result("Edit", json!({}));
        denied.rejected_before_dispatch = true;
        let mut failed = result("Write", json!({}));
        failed.result.as_mut().unwrap().success = false;
        for outcome in [
            permission,
            denied,
            failed,
            result("exec_command", json!({"status":"running","exit_code":0})),
            result("exec_command", json!({"status":"completed","exit_code":1})),
            result(
                "write_stdin",
                json!({"status":"completed","exit_code":0,"output_log":{"next_offset":12}}),
            ),
            result("vendor::exec_command", completed.clone()),
            result("Read", json!({})),
        ] {
            observe(&mut progress, &outcome);
            assert!(progress.finish_round(true).is_none());
        }
        assert_eq!(progress.completed_batches, 0);
        let terminal = result("write_stdin", completed);
        let mut milestones = Vec::new();
        for i in 1..=40 {
            observe(&mut progress, &terminal);
            if progress.finish_round(true).is_some() {
                milestones.push(i);
            }
        }
        assert_eq!(milestones, [4, 8, 16, 32]);
    }

    #[test]
    fn quiet_advisory_keeps_running_evidence_and_bounds_identifiers() {
        let handle = "中🪷".repeat(100);
        let packet = render_quiet_command_advisory(QuietCommandEvidence {
            session_id: handle.clone(),
            tool_call_id: "poll-1".into(),
            elapsed_ms: u64::MAX,
            output_idle_ms: 90_000,
            consecutive_empty_readouts: 6,
        });
        assert!(packet.is_ascii());
        assert!(packet.len() < 4096);
        let value: Value =
            serde_json::from_str(packet.strip_prefix(QUIET_COMMAND_ADVISORY_PREFIX).unwrap())
                .unwrap();
        let evidence = &value["evidence"];
        let bounded = evidence["session_id"].as_str().unwrap();
        assert_eq!(bounded.chars().count(), MAX_ID_CHARS);
        assert!(handle.starts_with(bounded));
        assert_eq!(evidence["identifiers_shortened"], true);
        assert_eq!(evidence["tool_call_id"], "poll-1");
        assert_eq!(evidence["elapsed_ms"], u64::MAX);
        assert_eq!(evidence["last_status"], "running");
        assert_eq!(evidence["exit_observed"], false);
        assert!(evidence.get("exit_code").is_none());
        assert!(value.get("exhaustion").is_none());
    }
}
