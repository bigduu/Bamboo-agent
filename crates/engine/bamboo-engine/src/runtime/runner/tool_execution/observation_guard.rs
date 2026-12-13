//! Guard only completed observations. Running commands and interactive input
//! remain with the owned process monitor. Never retain input or output bytes.
use super::per_call::ToolExecutionOutcome;
use bamboo_agent_core::tools::{parse_tool_args, ToolCall};
use bamboo_domain::Session;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

type Fingerprint = [u8; 32];
#[derive(Debug, Default, Clone)]
pub(super) struct Guard {
    last: Option<(Fingerprint, Fingerprint)>,
    repetitions: u32,
    polls: u32,
    empty: u32,
}
fn key(call: &ToolCall, name: &str) -> Option<Fingerprint> {
    let mut input = parse_tool_args(&call.function.arguments).ok()?;
    match name {
        "Read" | "Grep" | "Glob" | "GetFileInfo" => {}
        "exec_command" => {
            let cmd = input["cmd"].as_str()?.trim();
            // Only observational commands can be withheld. Commands with
            // redirection, substitution, chaining or an output file are opaque.
            if !cmd
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b" ./_,-=:@".contains(&b))
                || !([
                    "gh pr view ",
                    "gh pr checks ",
                    "gh run view ",
                    "gh issue view ",
                    "git status ",
                    "git rev-parse ",
                    "git diff ",
                    "cat ",
                    "printf ",
                    "echo ",
                ]
                .iter()
                .any(|p| cmd.starts_with(p))
                    || cmd == "git status")
                || cmd.contains("--output")
                || cmd.contains("--web")
                || cmd.contains("--watch")
            {
                return None;
            }
            input.as_object_mut()?.remove("yield_time_ms");
        }
        _ => return None,
    }
    input.sort_all_objects();
    let mut hash = Sha256::new();
    hash.update(name.as_bytes());
    hash.update(serde_json::to_vec(&input).ok()?);
    Some(hash.finalize().into())
}

impl Guard {
    pub(super) fn blocked(&self, call: &ToolCall, admitted: Option<&str>) -> bool {
        self.repetitions >= 3
            && self
                .last
                .is_some_and(|(old, _)| admitted.and_then(|n| key(call, n)) == Some(old))
    }
    fn sample(&mut self, k: Fingerprint, data: &[u8]) {
        let pair = (k, Sha256::digest(data).into());
        self.repetitions = if self.last == Some(pair) {
            self.repetitions.saturating_add(1)
        } else {
            1
        };
        self.last = Some(pair)
    }
    pub(super) fn observe(
        &mut self,
        session: &mut Session,
        call: &ToolCall,
        admitted: Option<&str>,
        outcome: &mut ToolExecutionOutcome,
    ) {
        if outcome.rejected_before_dispatch
            || outcome.needs_human.is_some()
            || outcome.output_cap.is_none()
        {
            return;
        }
        let Some(name) = admitted else { return };
        let empty = super::quiet_poll::empty_running_poll_handle(call, outcome, admitted).is_some();
        if name == "write_stdin"
            && parse_tool_args(&call.function.arguments)
                .is_ok_and(|a| a["chars"].as_str() == Some("") && a["eof"] != true)
        {
            self.polls = self.polls.saturating_add(1);
            self.empty = self.empty.saturating_add(u32::from(empty));
        }
        let before = self.repetitions;
        let mut observed = false;
        if let (Some(k), Ok(result)) = (key(call, name), &mut outcome.result) {
            if result.success && result.images.is_empty() {
                if name == "exec_command" {
                    if let Ok(mut response) = serde_json::from_str::<Value>(&result.result) {
                        if response["exit_code"].is_number()
                            && response["output"].is_string()
                            && response["status"] != "running"
                            && response.get("output_omitted_bytes").is_none_or(|v| v == 0)
                        {
                            let data = json!([
                                response["exit_code"],
                                response["output"],
                                response["error"]
                            ]);
                            self.sample(k, data.to_string().as_bytes());
                            observed = true;
                            if self.repetitions >= 2 {
                                response["unchanged"] = json!(true);
                                if self.repetitions >= 3 {
                                    response["stalled"] = json!(true);
                                    response["next_action"]=json!("Change strategy, wait for a condition, or report the blocker before retrying.");
                                }
                                result.result = response.to_string();
                            }
                        }
                    }
                } else {
                    self.sample(k, result.result.as_bytes());
                    observed = true;
                }
            }
        }
        if !observed {
            self.last = None;
            self.repetitions = 0;
        }
        if self.repetitions >= 2 || before >= 2 || name == "write_stdin" {
            session.metadata.insert(
                bamboo_orchestration::conditions::PROGRESS.into(),
                json!({
                    "no_progress_iterations":self.repetitions.saturating_sub(1),
                    "stalled":self.repetitions>=3,
                    "empty_poll_ratio":f64::from(self.empty)/f64::from(self.polls.max(1)),
                    "polls":self.polls,
                    "empty_polls":self.empty,
                    "observed_at":chrono::Utc::now()
                })
                .to_string(),
            );
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn command(cmd: &str) -> ToolCall {
        serde_json::from_value(json!({"id":"1","type":"function","function":{"name":"exec_command","arguments":json!({"cmd":cmd}).to_string()}})).unwrap()
    }
    #[test]
    fn three_identical_finished_reads_stall_but_a_new_target_is_allowed() {
        let mut guard = Guard::default();
        let mut session = Session::new("caller", "m");
        let cmd = command("gh pr view 7 --json state");
        for i in 1..=3 {
            let mut outcome = ToolExecutionOutcome {
                output_cap: Some(None),
                permission_replay_origin: None,
                portable_tool: None,
                post_tool_hook_eligible: true,
                needs_human: None,
                managed_running_violation: false,
                rejected_before_dispatch: false,
                tool_duration: std::time::Duration::ZERO,
                result: Ok(bamboo_agent_core::ToolResult::text(
                    true,
                    json!({"status":"exited","exit_code":0,"output":"OPEN","wall_time_seconds":i})
                        .to_string(),
                )),
            };
            guard.observe(&mut session, &cmd, Some("exec_command"), &mut outcome);
            let result: Value = serde_json::from_str(&outcome.result.unwrap().result).unwrap();
            assert_eq!(result["unchanged"] == true, i >= 2);
            assert_eq!(result["stalled"] == true, i >= 3);
        }
        assert!(guard.blocked(&cmd, Some("exec_command")));
        assert!(!guard.blocked(&command("gh pr view 8 --json state"), Some("exec_command")));
        let state = bamboo_orchestration::status::snapshot(&session, chrono::Utc::now());
        assert_eq!(state["progress"]["empty_polls"], 0);
        assert_eq!(state["next_action"], "change_strategy");
    }

    #[test]
    fn changes_and_new_targets_can_proceed() {
        let mut guard = Guard::default();
        let call = command("gh pr view 10 --json state");
        let k = key(&call, "exec_command").unwrap();
        for _ in 0..3 {
            guard.sample(k, b"open")
        }
        assert!(guard.blocked(&call, Some("exec_command")));
        assert!(!guard.blocked(&command("gh pr view 11 --json state"), Some("exec_command")));
        assert!(key(&command("git status && echo hello"), "exec_command").is_none());
        guard.sample(k, b"merged");
        assert!(!guard.blocked(&call, Some("exec_command")));
    }
}
