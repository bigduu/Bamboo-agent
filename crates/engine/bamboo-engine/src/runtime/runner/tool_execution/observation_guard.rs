//! Guard only completed observations. Running commands and interactive input
//! remain with the owned process monitor. Never retain input or output bytes.
use super::per_call::ToolExecutionOutcome;
use bamboo_agent_core::tools::{parse_tool_args, ToolCall};
use bamboo_domain::Session;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::VecDeque;

type Fingerprint = [u8; 32];
const RECENT_COMMANDS: usize = 32;
const RESULT_FIELDS: [&str; 3] = ["exit_code", "output", "error"];
type CommandResult = [Fingerprint; RESULT_FIELDS.len()];

#[derive(Debug, Default, Clone)]
pub(super) struct Guard {
    last: Option<(Fingerprint, Fingerprint)>,
    commands: VecDeque<(Fingerprint, CommandResult)>,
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

    /// A previous result for this target can inform the next request even if
    /// other checks intervened. Only consecutive samples count toward a stall.
    fn command_changes(
        &mut self,
        target: Fingerprint,
        response: &Value,
    ) -> Option<Vec<&'static str>> {
        let fields: CommandResult =
            RESULT_FIELDS.map(|name| Sha256::digest(response[name].to_string()).into());
        self.sample(target, fields.as_flattened());

        let prior = self
            .commands
            .iter()
            .position(|(key, _)| *key == target)
            .and_then(|index| self.commands.remove(index));
        if self.commands.len() == RECENT_COMMANDS {
            self.commands.pop_front();
        }
        self.commands.push_back((target, fields));
        let (_, previous) = prior?;
        Some(
            RESULT_FIELDS
                .into_iter()
                .enumerate()
                .filter_map(|(index, name)| (fields[index] != previous[index]).then_some(name))
                .collect(),
        )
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
        let observed_at = chrono::Utc::now();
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
                            if let Some(changed) = self.command_changes(k, &response) {
                                response["observed_at"] = json!(observed_at);
                                response["unchanged"] = json!(changed.is_empty());
                                if !changed.is_empty() {
                                    response["changed_fields"] = json!(changed);
                                }
                                if self.repetitions >= 3 {
                                    response["stalled"] = json!(true);
                                    response["next_action"] = json!("Change strategy, wait for a condition, or report the blocker before retrying.");
                                }
                                result.result = response.to_string();
                            }
                            observed = true;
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
                    "observed_at": observed_at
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
    fn observe(
        history: &mut Guard,
        session: &mut Session,
        cmd: &ToolCall,
        response: Value,
    ) -> Value {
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
                response.to_string(),
            )),
        };
        history.observe(session, cmd, Some("exec_command"), &mut outcome);
        serde_json::from_str(&outcome.result.unwrap().result).unwrap()
    }

    #[test]
    fn interleaved_results_compare_with_the_previous_complete_read_of_each_target() {
        let mut history = Guard::default();
        let mut session = Session::new("caller", "m");
        let a = command("gh pr view 7 --json state");
        let b = command("gh pr view 8 --json state");
        let first = json!({"status":"exited","exit_code":0,"output":"OPEN","wall_time_seconds":1});
        let mut read =
            |call: &ToolCall, response: Value| observe(&mut history, &mut session, call, response);
        assert_eq!(read(&a, first.clone()), first);
        assert_eq!(read(&b, first.clone()), first);

        let mut later = first.clone();
        later["wall_time_seconds"] = json!(2);
        let same = read(&a, later);
        assert_eq!(same["unchanged"], true);
        assert_eq!(same["wall_time_seconds"], 2);
        assert_eq!(same["output"], "OPEN");
        assert!(same.get("stalled").is_none());
        assert!(same.get("changed_fields").is_none());
        chrono::DateTime::parse_from_rfc3339(same["observed_at"].as_str().unwrap()).unwrap();

        let changed = read(
            &b,
            json!({"status":"exited","exit_code":0,"output":"MERGED"}),
        );
        assert_eq!(changed["unchanged"], false);
        assert_eq!(changed["changed_fields"], json!(["output"]));
        assert_eq!(changed["output"], "MERGED");
        let unchanged = read(&a, first.clone());
        assert_eq!(unchanged["unchanged"], true);
        assert!(unchanged.get("stalled").is_none());
        let error = read(
            &b,
            json!({"status":"exited","exit_code":1,"output":"MERGED","error":"failed"}),
        );
        assert_eq!(error["changed_fields"], json!(["exit_code", "error"]));
        assert_eq!(history.repetitions, 1);
        assert_eq!(
            observe(&mut Guard::default(), &mut session, &a, first.clone()),
            first
        );
    }

    #[test]
    fn running_and_incomplete_results_cannot_replace_a_complete_observation() {
        let mut history = Guard::default();
        let mut session = Session::new("caller", "m");
        let cmd = command("gh pr checks 7");
        let finished = json!({"status":"exited","exit_code":0,"output":"green"});
        assert_eq!(
            observe(&mut history, &mut session, &cmd, finished.clone()),
            finished
        );
        for partial in [
            json!({"status":"running","exit_code":0,"output":"green"}),
            json!({"status":"exited","exit_code":0,"output":"gr","output_omitted_bytes":3}),
            json!({"status":"exited","output":"green"}),
        ] {
            assert_eq!(
                observe(&mut history, &mut session, &cmd, partial.clone()),
                partial
            );
        }
        let next = observe(&mut history, &mut session, &cmd, finished);
        assert_eq!(next["unchanged"], true);
        assert!(next.get("stalled").is_none());
    }

    #[test]
    fn recent_command_results_evict_the_least_recently_observed_target() {
        let mut history = Guard::default();
        let mut session = Session::new("caller", "m");
        let mut check = |id| {
            let cmd = command(&format!("gh pr view {id} --json state"));
            observe(
                &mut history,
                &mut session,
                &cmd,
                json!({"status":"exited","exit_code":0,"output":"OPEN"}),
            )
        };
        for i in 1..=32 {
            assert!(check(i).get("unchanged").is_none());
        }
        assert_eq!(check(1)["unchanged"], true);
        assert!(check(33).get("unchanged").is_none());
        assert_eq!(check(1)["unchanged"], true);
        assert!(check(2).get("unchanged").is_none());
    }

    #[test]
    fn three_identical_finished_reads_stall_but_a_new_target_is_allowed() {
        let mut guard = Guard::default();
        let mut session = Session::new("caller", "m");
        let cmd = command("gh pr view 7 --json state");
        for i in 1..=3 {
            let result = observe(
                &mut guard,
                &mut session,
                &cmd,
                json!({"status":"exited","exit_code":0,"output":"OPEN","wall_time_seconds":i}),
            );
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
