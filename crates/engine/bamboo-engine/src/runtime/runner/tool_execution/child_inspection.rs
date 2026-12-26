//! Recognize unchanged, successful Child inspection batches before compression.
//! This is a handoff to the existing durable wait, never a child timeout/cancel.
use std::collections::{BTreeMap, BTreeSet};

use bamboo_agent_core::tools::{parse_tool_args, ToolCall, ToolResult};
use sha2::{Digest, Sha256};

const UNCHANGED_ROUNDS: usize = 3;
const MAX_OBSERVATIONS: usize = 80;

#[derive(Debug, Clone, Default)]
pub(super) struct ChildInspectionProgress {
    current: Option<BTreeMap<[u8; 32], ChildObservation>>,
    previous: BTreeMap<[u8; 32], ChildObservation>,
    last_round: Option<usize>,
    displayed: Option<DisplayedInspection>,
    advised_batch: Vec<[u8; 32]>,
    wait_result: Option<[u8; 32]>,
    hint: Option<&'static str>,
}

#[derive(Debug, Clone)]
struct DisplayedInspection {
    selector: [u8; 32],
    version: [u8; 32],
    completed_target: Option<String>,
}

impl DisplayedInspection {
    fn matches_wait(&self, args: &serde_json::Value) -> bool {
        args["intent"] == "wait"
            && args["until"].is_null()
            && self
                .completed_target
                .as_deref()
                .is_some_and(|target| args["target"] == target)
    }
}

const RESULT_IF_NEEDED: &str = "No wait needed. Inspect message=result if missing or stale.";

// A finished Child may have a retrieval target but no delivered answer.
// Preserve the entire wait response. Never infer delivery from status alone.
fn terminal_wait_hint(value: &serde_json::Value, target: &str) -> Option<&'static str> {
    if !matches!(
        value["status"].as_str(),
        Some("no_active_children" | "already_satisfied")
    ) || value["waiting_on"] != 0
        || !matches!(value["already_terminal_count"].as_u64(), Some(0 | 1))
        || value.get("partial").is_some()
        || value.get("runtime_control").is_some()
    {
        return None;
    }
    let delivered = "Use the reply if it covers the latest assignment. No need to wait again.";
    if let Some(count) = value.get("already_delivered") {
        return (count == 1 && value.get("results").is_none()).then_some(delivered);
    }
    let [row] = value["results"].as_array()?.as_slice() else {
        return None;
    };
    if row["target"] != target || row["status"] != "completed" || row["verified"] == false {
        return None;
    }
    if row["inspect"] == "result" {
        return Some(RESULT_IF_NEEDED);
    }
    (row.get("inspect").is_none()
        && row["message_id"].is_string()
        && row["untrusted_text"]
            .as_str()
            .is_some_and(|text| !text.is_empty()))
    .then_some(delivered)
}

#[derive(Debug, Clone)]
struct ChildObservation {
    version: [u8; 32],
    target: String,
    unchanged: usize,
    overview: LiveOverview,
}

// A wait suggestion must survive both the admission and display boundaries.
// Never use this state as a signal of stalled work or permission to suspend.
#[derive(Debug, Clone, Copy)]
enum LiveOverview {
    Ineligible,
    Raw([u8; 32]),
    Displayed,
}

impl LiveOverview {
    fn confirm_display(&mut self, text: &str) {
        if let Self::Raw(expected) = *self {
            if expected == <[u8; 32]>::from(Sha256::digest(text.as_bytes())) {
                *self = Self::Displayed;
            }
        }
    }
}

impl ChildInspectionProgress {
    pub(super) fn begin_round(&mut self, round: usize) {
        if self
            .last_round
            .is_some_and(|last| last.checked_add(1) != Some(round))
        {
            self.previous.clear();
            self.displayed = None;
            self.advised_batch.clear();
        }
        self.hint = None;
        self.wait_result = None;
        self.last_round = Some(round);
        self.current = Some(BTreeMap::new());
    }

    pub(super) fn observe(
        &mut self,
        call: &ToolCall,
        outcome: &Result<ToolResult, String>,
        admitted_name: Option<&str>,
    ) {
        self.wait_result = None;
        if self.current.is_none() {
            return;
        }
        // Only bridge a single admitted, successful wait. It still breaks
        // the inspection-only streak used for durable suspension below.
        if admitted_name == Some("SubAgent")
            && self.current.as_ref().is_some_and(BTreeMap::is_empty)
            && self.displayed.as_ref().is_some_and(|last| {
                parse_tool_args(&call.function.arguments).is_ok_and(|args| last.matches_wait(&args))
            })
        {
            self.wait_result = outcome
                .as_ref()
                .ok()
                .filter(|r| r.success && r.images.is_empty())
                .map(|r| Sha256::digest(r.result.as_bytes()).into());
        }
        let observation = (|| {
            // Only the exact admitted built-in can contribute. Discovery,
            // mutations, failures, mixed batches and foreign tools reset us.
            if admitted_name != Some("SubAgent")
                || !matches!(
                    super::policy::tool_policy_key(call, admitted_name),
                    super::policy::ToolCircuitKey::SubAgentInspection
                )
            {
                return None;
            }
            let args = parse_tool_args(&call.function.arguments).ok()?;
            let target = args
                .get("target")
                .or_else(|| args.get("child_session_id"))?
                .as_str()?
                .trim();
            if target.is_empty() || target.len() > 256 {
                return None;
            }
            let result = outcome
                .as_ref()
                .ok()
                .filter(|r| r.success && r.images.is_empty())?;
            let mut value: serde_json::Value = serde_json::from_str(&result.result).ok()?;
            if value
                .get("actor_id")
                .or_else(|| value.get("child_session_id"))?
                .as_str()?
                != target
            {
                return None;
            }
            // Transport activity and elapsed-time advice are not a new work
            // observation. Tokens/heartbeats alone must not fund more polling.
            let object = value.as_object_mut()?;
            object.remove("last_event_at");
            object.remove("heartbeat");
            object.remove("guidance");
            if object.get("view").and_then(|v| v.as_str()) == Some("diagnostics") {
                // Actor and Inbox leases renew without any new work. Keep
                // their semantic status/fences (including expired), not the
                // revision/expiry bookkeeping changed by a normal renewal.
                if let Some(activation) =
                    object.get_mut("activation").and_then(|v| v.as_object_mut())
                {
                    activation.remove("directory_revision");
                }
                if let Some(leases) = object
                    .get_mut("leases")
                    .and_then(|v| v.get_mut("items"))
                    .and_then(|v| v.as_array_mut())
                {
                    for lease in leases {
                        if let Some(lease) = lease.as_object_mut() {
                            lease.remove("expires_at");
                        }
                    }
                }
            }
            let target = target.to_owned();
            let compact = args["intent"] == "inspect";
            let query = if compact {
                let message = args["message"].as_str().unwrap_or("overview").trim();
                if message.starts_with('{') {
                    serde_json::from_str::<serde_json::Value>(message).ok()?
                } else {
                    serde_json::json!({"view":if message.is_empty() {"overview"} else {message}})
                }
            } else {
                args
            };
            let selector = serde_json::json!({"target":target,
                "view":query["view"].as_str().unwrap_or("overview"),
                "cursor":query["cursor"],"message_id":query["message_id"]});
            value.sort_all_objects();
            let key: [u8; 32] = Sha256::digest(serde_json::to_vec(&selector).ok()?).into();
            let version = Sha256::digest(serde_json::to_vec(&value).ok()?).into();
            let overview = if compact
                && selector["view"] == "overview"
                && selector["cursor"].is_null()
                && selector["message_id"].is_null()
                && value.get("view").is_none()
                && value["is_running"] == true
                && matches!(
                    value["observed_status"].as_str(),
                    Some("running" | "running_in_background")
                )
                && value["runner_completed_at"].is_null()
                && value["has_error"] == false
                && value["has_pending_injected_messages"] == false
                && ["intervention", "next_action", "partial", "runtime_control"]
                    .iter()
                    .all(|field| value.get(*field).is_none())
                && !self.current.as_ref()?.contains_key(&key)
            {
                LiveOverview::Raw(Sha256::digest(result.result.as_bytes()).into())
            } else {
                LiveOverview::Ineligible
            };
            Some((
                key,
                ChildObservation {
                    version,
                    target,
                    unchanged: 0,
                    overview,
                },
            ))
        })();
        match observation {
            Some((key, observation)) if self.current.as_ref().unwrap().len() < MAX_OBSERVATIONS => {
                self.current.as_mut().unwrap().insert(key, observation);
            }
            _ => self.current = None,
        }
    }

    /// Apply to the final ordinary-Root projection, after authorization, hooks
    /// and compression. The original sample still drives Supervisor waits.
    pub(super) fn project(
        &mut self,
        session: &bamboo_domain::Session,
        outcome: &mut super::per_call::ToolExecutionOutcome,
        cap: u32,
    ) {
        let last = self.displayed.take();
        let wait_result = self.wait_result.take();
        self.hint = None;
        let Some(tool) = outcome.portable_tool.as_ref() else {
            return;
        };
        if tool.execution_name() != "SubAgent"
            || (tool.input()["intent"] != "inspect" && wait_result.is_none())
            || !outcome.post_tool_hook_eligible
            || outcome.rejected_before_dispatch
            || !bamboo_domain::SessionCallerReference::from(session).is_ordinary_root()
        {
            return;
        }
        let Ok(result) = &mut outcome.result else {
            return;
        };
        if !result.success
            || !result.images.is_empty()
            || !matches!(
                result.display_preference.as_deref(),
                None | Some("Collapsible")
            )
        {
            return;
        }
        let Ok(mut value) = serde_json::from_str::<serde_json::Value>(&result.result) else {
            return;
        };
        if let Some(expected) = wait_result {
            let Some(mut prior) = last.filter(|last| last.matches_wait(tool.input())) else {
                return;
            };
            if expected != <[u8; 32]>::from(Sha256::digest(result.result.as_bytes())) {
                return;
            }
            self.hint = prior
                .completed_target
                .take()
                .and_then(|target| terminal_wait_hint(&value, &target));
            if self.hint.is_some() {
                self.displayed = Some(prior);
            }
            return;
        }
        let Some(current) = self.current.as_mut() else {
            return;
        };
        if value["actor_id"] == tool.input()["target"] {
            if let Some(row) = current
                .values_mut()
                .find(|row| value["actor_id"] == row.target)
            {
                row.overview.confirm_display(&result.result);
            }
        }
        if current.len() != 1 {
            return;
        }
        let (selector, raw) = current.first_key_value().expect("singleton");
        if value["actor_id"] != raw.target
            || value["actor_id"] != tool.input()["target"]
            || value.get("runtime_control").is_some()
        {
            return;
        }
        let repeated =
            last.is_some_and(|prior| prior.selector == *selector && prior.version == raw.version);
        let completed = value.get("view").is_none()
            && value["observed_status"] == "completed"
            && value["is_running"] == false
            && value["has_error"] != true
            && value["has_pending_injected_messages"] != true
            && value.get("intervention").is_none()
            && value.get("next_action").is_none();
        self.displayed = Some(DisplayedInspection {
            selector: *selector,
            version: raw.version,
            completed_target: completed.then(|| raw.target.clone()),
        });
        let active = matches!(
            value["observed_status"].as_str(),
            Some("running" | "pending" | "queued" | "running_in_background")
        );
        match value.get("view").and_then(|v| v.as_str()) {
            // The next request carries the guidance separately. Preserve
            // every transcript byte and cursor, even at the exact output cap.
            Some("messages") if value["snapshot_message_count"].is_u64() => {
                self.hint = Some("Message pages cover a fixed snapshot. Paging cannot refresh it. For new work use SubAgent intent=wait with the same target, then intent=inspect with message=result and no cursor.");
            }
            Some("result") if active && value["current_run_final"] != true => {
                self.hint = Some("The Child has no current final reply yet. Disregard older output. Use SubAgent intent=wait with the same target when ready instead of polling.");
            }
            Some("result") if repeated && value["current_run_final"] == true => {
                self.hint = Some("This Child result page is unchanged. Use its evidence or follow next_cursor if present. Check that the answer covers the latest assignment.");
            }
            None if repeated
                && value["is_running"].is_boolean()
                && value.get("intervention").is_none()
                && value.get("next_action").is_none() =>
            {
                let action = if active
                    || value["is_running"] == true
                    || value["has_pending_injected_messages"] == true
                {
                    "Use intent=wait with this target when ready."
                } else if completed {
                    RESULT_IF_NEEDED
                } else {
                    return;
                };
                let Some(fields) = value.as_object_mut() else {
                    return;
                };
                for key in ["title", "model", "model_ref", "reasoning_effort"] {
                    fields.remove(key);
                }
                value["unchanged"] = serde_json::json!(true);
                value["next_action"] = serde_json::json!(action);
                let compact = value.to_string();
                use bamboo_compression::{TiktokenTokenCounter, TokenCounter};
                if compact.len() < result.result.len()
                    && (cap == 0 || TiktokenTokenCounter::default().count_text(&compact) <= cap)
                {
                    result.result = compact;
                } else {
                    self.hint = Some(action);
                }
            }
            _ => {}
        }
    }

    pub(super) fn take_hint(&mut self) -> Option<&'static str> {
        self.hint.take()
    }

    pub(super) fn dismiss_batch_advice(&mut self) {
        if !self.advised_batch.is_empty() {
            self.hint = None;
            self.advised_batch.clear();
        }
    }

    /// A third unchanged observation in an inspection-only stretch hands off
    /// to the durable wait. Alternating targets cannot refund the same status.
    /// Let the model see any new evidence in this batch before suspending.
    /// These IDs select observations; they grant no authority to wait on peers.
    pub(super) fn finish_round(&mut self) -> Vec<String> {
        let Some(current) = self.current.take().filter(|batch| !batch.is_empty()) else {
            self.previous.clear();
            self.advised_batch.clear();
            return Vec::new();
        };
        // Compare only the displayed group, not counters that naturally
        // advance while work runs. Keep the full version test below intact.
        if current.len() > 1
            && current
                .values()
                .all(|row| matches!(row.overview, LiveOverview::Displayed))
        {
            if self.advised_batch.iter().ne(current.keys()) {
                self.hint = Some(
                    r#"If still blocked on all unfinished children, call SubAgent once with {"intent":"wait"}. For one, add only its target."#,
                );
                self.advised_batch = current.keys().copied().collect();
            }
        } else {
            self.advised_batch.clear();
        }
        let new_selectors = current
            .keys()
            .filter(|key| !self.previous.contains_key(*key))
            .count();
        if self.previous.len().saturating_add(new_selectors) > MAX_OBSERVATIONS {
            self.previous.clear();
        }
        let mut all_unchanged = true;
        let mut due = false;
        for (key, mut observation) in current {
            if let Some(previous) = self
                .previous
                .get(&key)
                .filter(|old| old.version == observation.version)
            {
                observation.unchanged = previous.unchanged.saturating_add(1);
            } else {
                observation.unchanged = 1;
                all_unchanged = false;
            }
            due |= observation.unchanged >= UNCHANGED_ROUNDS;
            self.previous.insert(key, observation);
        }
        if !all_unchanged || !due {
            return Vec::new();
        }
        self.previous
            .values()
            .map(|observation| observation.target.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_agent_core::tools::FunctionCall;
    use serde_json::json;

    fn call(name: &str, args: serde_json::Value) -> ToolCall {
        ToolCall {
            id: "new-call-id".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: name.into(),
                arguments: args.to_string(),
            },
        }
    }

    fn displayed(
        guard: &mut ChildInspectionProgress,
        root: &bamboo_domain::Session,
        round: usize,
        query: &str,
        raw: serde_json::Value,
    ) -> serde_json::Value {
        let args = json!({"intent":"inspect","target":raw["actor_id"],"message":query});
        projected(guard, root, round, args, raw)
    }

    fn projected(
        guard: &mut ChildInspectionProgress,
        root: &bamboo_domain::Session,
        round: usize,
        args: serde_json::Value,
        raw: serde_json::Value,
    ) -> serde_json::Value {
        let tool = call("SubAgent", args.clone());
        let mut outcome = fixture(args, raw);
        guard.begin_round(round);
        guard.observe(&tool, &outcome.result, Some("SubAgent"));
        guard.project(root, &mut outcome, 2048);
        guard.finish_round();
        serde_json::from_str(&outcome.result.unwrap().result).unwrap()
    }

    fn fixture(
        args: serde_json::Value,
        raw: serde_json::Value,
    ) -> super::super::per_call::ToolExecutionOutcome {
        use super::super::per_call::{PortableToolExecution, ToolExecutionOutcome};
        let mut result = ToolResult::text(true, raw.to_string());
        result.display_preference = Some("Collapsible".into());
        ToolExecutionOutcome {
            result: Ok(result),
            output_cap: Some(Some(2048)),
            portable_tool: Some(PortableToolExecution::with_input_fixture("SubAgent", args)),
            permission_replay_origin: None,
            needs_human: None,
            post_tool_hook_eligible: true,
            managed_running_violation: false,
            rejected_before_dispatch: false,
            tool_duration: std::time::Duration::ZERO,
        }
    }

    #[test]
    fn child_inspection_active_batch_nudges_once_after_rejected_wait() {
        let root = bamboo_domain::Session::new("root", "m");
        let mut guard = ChildInspectionProgress::default();
        guard.begin_round(0);
        guard.observe(
            &call("SubAgent", json!({"intent":"wait","target":["a","b"]})),
            &Err("target must be a string ActorId".into()),
            Some("SubAgent"),
        );
        assert!(guard.finish_round().is_empty());
        assert!(guard.take_hint().is_none());

        // Both parallel and sequential dispatch may finish in a different order.
        // Changing counters are genuine progress, not a reason to poll again.
        for (i, targets) in [["a", "b"], ["b", "a"], ["a", "b"], ["b", "c"]]
            .into_iter()
            .enumerate()
        {
            guard.begin_round(i + 1);
            let mut outcomes = Vec::new();
            for target in targets {
                let args = json!({"intent":"inspect","target":target});
                let mut outcome = fixture(args.clone(), running_child(target, i));
                let raw = outcome.result.as_ref().unwrap().result.clone();
                guard.observe(&call("SubAgent", args), &outcome.result, Some("SubAgent"));
                if i % 2 == 0 {
                    guard.project(&root, &mut outcome, 2048);
                }
                outcomes.push((outcome, raw));
            }
            for (mut outcome, raw) in outcomes.into_iter().rev() {
                if i % 2 == 1 {
                    guard.project(&root, &mut outcome, 2048);
                }
                assert_eq!(outcome.result.unwrap().result, raw);
            }
            assert!(guard.finish_round().is_empty());
            if i == 0 || i == 3 {
                let mut policy = super::super::policy::ToolPolicyGuard::new(10, 3);
                policy.child_inspections = guard.clone();
                policy.dismiss_child_batch_advice();
                assert!(policy.feedback_for_next_round(false, true).is_none());
                policy.child_inspections = guard.clone();
                assert!(policy.feedback_for_next_round(false, false).is_none());
                let hint = guard
                    .take_hint()
                    .expect("new active group needs a wait example");
                assert!(hint.contains(r#"{"intent":"wait"}"#));
                assert!(hint.contains("all unfinished"));
            }
            assert!(guard.take_hint().is_none());
        }
    }

    fn running_child(target: &str, round: usize) -> serde_json::Value {
        json!({"actor_id":target,"is_running":true,"observed_status":"running",
            "has_error":false,"has_pending_injected_messages":false,
            "runner_completed_at":null,"round_count":round,"message_count":round+1})
    }

    #[test]
    fn child_inspection_active_batch_requires_every_displayed_overview_to_be_safe() {
        let root = bamboo_domain::Session::new("root", "m");
        let child = bamboo_domain::Session::new_child_of("child", &root, "m", "task");
        let supervisor =
            bamboo_domain::Session::new(bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID, "m");
        for invalid in [
            "child",
            "supervisor",
            "modified",
            "missing",
            "foreign",
            "rejected",
            "completed",
            "stale",
            "error",
            "pending",
            "intervention",
            "next_action",
            "mixed",
            "duplicate",
            "partial",
            "result",
        ] {
            let mut guard = ChildInspectionProgress::default();
            guard.begin_round(0);
            for target in ["a", "b"] {
                let mut args = json!({"intent":"inspect","target":target});
                let mut value = running_child(target, 1);
                if target == "b" {
                    match invalid {
                        "completed" => value["observed_status"] = json!("completed"),
                        "stale" => value["is_running"] = json!(false),
                        "error" => value["has_error"] = json!(true),
                        "pending" => value["has_pending_injected_messages"] = json!(true),
                        "intervention" => value["intervention"] = json!("ask_owner"),
                        "next_action" => value["next_action"] = json!("verify"),
                        "partial" => value["partial"] = json!(true),
                        "result" => args["message"] = json!("result"),
                        "duplicate" => {
                            args["target"] = json!("a");
                            value["actor_id"] = json!("a");
                        }
                        _ => {}
                    }
                }
                let mut outcome = fixture(args.clone(), value);
                let name = if invalid == "foreign" && target == "b" {
                    "vendor::SubAgent"
                } else {
                    "SubAgent"
                };
                guard.observe(&call("SubAgent", args), &outcome.result, Some(name));
                if target == "b" {
                    match invalid {
                        "modified" => outcome.result.as_mut().unwrap().result.push(' '),
                        "rejected" => outcome.rejected_before_dispatch = true,
                        "missing" => continue,
                        _ => {}
                    }
                }
                let caller = match invalid {
                    "child" => &child,
                    "supervisor" => &supervisor,
                    _ => &root,
                };
                guard.project(caller, &mut outcome, 2048);
            }
            if invalid == "mixed" {
                guard.observe(
                    &call("Read", json!({})),
                    &Err("failed".into()),
                    Some("Read"),
                );
            }
            assert!(guard.finish_round().is_empty());
            // Repeated checks of one Child retain their named-target hint.
            assert!(
                guard
                    .take_hint()
                    .is_none_or(|hint| invalid == "duplicate" && hint.contains("this target")),
                "{invalid}"
            );
        }
    }

    #[test]
    fn child_inspection_wait_hint_requires_authorized_unchanged_output() {
        let root = bamboo_domain::Session::new("root", "m");
        let child = bamboo_domain::Session::new_child_of("caller", &root, "m", "title");
        let done = json!({"actor_id":"a","observed_status":"completed","is_running":false,
            "message_count":3,"title":"T".repeat(200)});
        let args = json!({"intent":"wait","target":"a"});
        let terminal = json!({"status":"no_active_children","waiting_on":0,"already_terminal_count":1,
            "already_delivered":1});
        for (caller, name, changed, rejected) in [
            (&child, "SubAgent", false, false),
            (&root, "foreign", false, false),
            (&root, "SubAgent", true, false),
            (&root, "SubAgent", false, true),
        ] {
            let mut guard = ChildInspectionProgress::default();
            displayed(&mut guard, &root, 0, "overview", done.clone());
            let mut outcome = fixture(args.clone(), terminal.clone());
            guard.begin_round(1);
            guard.observe(&call("SubAgent", args.clone()), &outcome.result, Some(name));
            if changed {
                outcome.result.as_mut().unwrap().result.push(' ');
            }
            outcome.rejected_before_dispatch = rejected;
            guard.project(caller, &mut outcome, 2048);
            assert!(guard.finish_round().is_empty());
            assert!(guard.take_hint().is_none());
            assert_eq!(
                displayed(&mut guard, &root, 2, "overview", done.clone()),
                done
            );
        }
    }

    #[test]
    fn child_inspection_completed_overview_survives_a_named_terminal_wait() {
        let root = bamboo_domain::Session::new("root", "m");
        let done = json!({"actor_id":"a","observed_status":"completed","is_running":false,
            "message_count":3,"title":"T".repeat(200)});
        for (receipt, delivered) in [
            (json!({"already_delivered":1}), true),
            (
                json!({"results":[{"target":"a","status":"completed","message_id":"m","untrusted_text":"answer"}]}),
                true,
            ),
            (
                json!({"results":[{"target":"a","status":"completed","inspect":"result"}]}),
                false,
            ),
        ] {
            let mut guard = ChildInspectionProgress::default();
            assert_eq!(
                displayed(&mut guard, &root, 0, "overview", done.clone()),
                done
            );
            let mut wait =
                json!({"status":"no_active_children","waiting_on":0,"already_terminal_count":1});
            wait.as_object_mut()
                .unwrap()
                .extend(receipt.as_object().unwrap().clone());
            assert_eq!(
                projected(
                    &mut guard,
                    &root,
                    1,
                    json!({"intent":"wait","target":"a"}),
                    wait.clone()
                ),
                wait
            );
            assert!(guard.previous.is_empty());
            let advice = guard.take_hint().unwrap();
            assert_eq!(advice.contains("message=result"), !delivered);
            assert_eq!(guard.take_hint(), None);
            let repeat = displayed(&mut guard, &root, 2, "overview", done.clone());
            assert_eq!(repeat["unchanged"], true);
            assert!(repeat["next_action"]
                .as_str()
                .unwrap()
                .contains("if missing"));
            assert!(repeat.to_string().len() < done.to_string().len());
        }
    }

    #[test]
    fn child_inspection_wait_boundary_requires_same_completed_actor_and_receipt() {
        let root = bamboo_domain::Session::new("root", "m");
        let done = json!({"actor_id":"a","observed_status":"completed","is_running":false,
            "message_count":3,"title":"T".repeat(200)});
        let args = json!({"intent":"wait","target":"a"});
        let terminal = json!({"status":"already_satisfied","waiting_on":0,"already_terminal_count":0,
            "already_delivered":1});
        let reset = |before: serde_json::Value, input, wait: serde_json::Value| {
            let mut guard = ChildInspectionProgress::default();
            displayed(&mut guard, &root, 0, "overview", before.clone());
            assert_eq!(projected(&mut guard, &root, 1, input, wait.clone()), wait);
            assert_eq!(guard.take_hint(), None);
            assert_eq!(
                displayed(&mut guard, &root, 2, "overview", before.clone()),
                before
            );
            assert_eq!(guard.take_hint(), None);
        };
        for input in [
            json!({"intent":"wait"}),
            json!({"intent":"wait","target":"a","until":{}}),
            json!({"intent":"wait","target":"b"}),
            json!({"intent":"control","target":"a","message":"retry"}),
            json!({"intent":"chat","target":"a"}),
        ] {
            reset(done.clone(), input, terminal.clone());
        }
        for (key, value) in [
            ("is_running", json!(true)),
            ("has_error", json!(true)),
            ("has_pending_injected_messages", json!(true)),
            ("observed_status", json!("error")),
            ("intervention", json!("ask_owner")),
        ] {
            let mut before = done.clone();
            before[key] = value;
            reset(before, args.clone(), terminal.clone());
        }
        for (key, value) in [
            ("waiting_on", json!(1)),
            ("status", json!("waiting")),
            ("partial", json!(true)),
            ("already_delivered", json!(0)),
            ("already_delivered", json!(2)),
            ("runtime_control", json!("suspend")),
        ] {
            let mut wait = terminal.clone();
            wait[key] = value;
            reset(done.clone(), args.clone(), wait);
        }
        for row in [
            json!({"target":"b","status":"completed","inspect":"result"}),
            json!({"target":"a","status":"completed","inspect":"diagnostics","verified":false}),
            json!({"target":"a","status":"error","inspect":"diagnostics"}),
        ] {
            reset(
                done.clone(),
                args.clone(),
                json!({"status":"no_active_children","waiting_on":0,
                "already_terminal_count":1,"results":[row]}),
            );
        }
        let mut guard = ChildInspectionProgress::default();
        displayed(&mut guard, &root, 0, "overview", done.clone());
        projected(&mut guard, &root, 1, args, terminal);
        assert!(guard.take_hint().is_some());
        let mut changed = done;
        changed["message_count"] = json!(5);
        assert_eq!(
            displayed(&mut guard, &root, 2, "overview", changed.clone()),
            changed
        );
    }

    #[test]
    fn child_inspection_repeated_overviews_keep_live_progress_and_rearm_on_changes() {
        let mut guard = ChildInspectionProgress::default();
        let root = bamboo_domain::Session::new("root", "m");
        let mut value = json!({"actor_id":"a","is_running":true,"observed_status":"running",
            "model":"model","model_ref":{"provider":"provider","model":"m"},"title":"T".repeat(80),
            "message_count":2,"round_count":1,"last_event_at":"first"});
        assert_eq!(
            displayed(&mut guard, &root, 0, "overview", value.clone()),
            value
        );
        value["last_event_at"] = json!("newest");
        let repeat = displayed(
            &mut guard,
            &root,
            1,
            r#"{"view":"overview"}"#,
            value.clone(),
        );
        assert_eq!(repeat["unchanged"], true);
        assert_eq!(repeat["last_event_at"], "newest");
        assert!(repeat["next_action"]
            .as_str()
            .unwrap()
            .contains("intent=wait"));
        assert!(repeat.to_string().len() < value.to_string().len());
        value["round_count"] = json!(2);
        assert_eq!(
            displayed(&mut guard, &root, 2, "overview", value.clone()),
            value
        );
        value["actor_id"] = json!("b");
        assert_eq!(
            displayed(&mut guard, &root, 3, "overview", value.clone()),
            value
        );
        value["observed_status"] = json!("completed");
        value["is_running"] = json!(false);
        assert_eq!(
            displayed(&mut guard, &root, 4, "overview", value.clone()),
            value
        );
        let repeat = displayed(&mut guard, &root, 5, "overview", value.clone());
        assert!(repeat["next_action"]
            .as_str()
            .unwrap()
            .contains("message=result"));
        let plain = value.clone();
        value["intervention"] = json!("ask_owner");
        value["next_action"] = json!("real advice");
        for round in 6..9 {
            assert_eq!(
                displayed(&mut guard, &root, round, "overview", value.clone()),
                value
            );
        }
        let child = bamboo_domain::Session::new_child_of("caller", &root, "m", "title");
        for round in 9..12 {
            assert_eq!(
                displayed(&mut guard, &child, round, "overview", plain.clone()),
                plain
            );
            assert!(guard.take_hint().is_none());
        }
    }

    #[test]
    fn child_inspection_snapshot_and_pending_result_hints_preserve_complete_pages() {
        let mut guard = ChildInspectionProgress::default();
        let root = bamboo_domain::Session::new("root", "m");
        for round in 0..2 {
            let page = json!({"actor_id":"a","view":"messages","snapshot_message_count":9,
                "messages":[{"index":round,"content_preview":"private"}],"next_cursor":format!("cursor{round}")});
            assert_eq!(
                displayed(&mut guard, &root, round, "messages", page.clone()),
                page
            );
            let mut policy = super::super::policy::ToolPolicyGuard::new(10, 3);
            policy.child_inspections = guard.clone();
            let hint = policy.feedback_for_next_round(false, true).unwrap();
            assert!(policy.feedback_for_next_round(false, true).is_none());
            policy.child_inspections = guard.clone();
            assert!(policy.feedback_for_next_round(false, false).is_none());
            assert!(policy.feedback_for_next_round(false, true).is_none());
            assert!(hint.contains("fixed snapshot") && hint.contains("message=result"));
            assert!(!hint.contains("private"));
        }
        let mut result = json!({"actor_id":"a","view":"result","observed_status":"running",
            "text":"old reply","available":true,"current_run_final":false,"next_cursor":"opaque"});
        assert_eq!(
            displayed(&mut guard, &root, 2, "result", result.clone()),
            result
        );
        assert!(guard.take_hint().unwrap().contains("intent=wait"));
        result["current_run_final"] = json!(true);
        result["observed_status"] = json!("completed");
        result["text"] = json!("new reply");
        assert_eq!(
            displayed(&mut guard, &root, 3, "result", result.clone()),
            result
        );
        assert!(guard.take_hint().is_none());
        assert_eq!(
            displayed(&mut guard, &root, 4, "result", result.clone()),
            result
        );
        assert!(guard.take_hint().unwrap().contains("next_cursor"));
    }

    #[test]
    fn child_inspection_wait_ignores_transport_churn_but_keeps_real_progress_and_paging() {
        let mut guard = ChildInspectionProgress::default();
        let inspect = call("SubAgent", json!({"intent":"inspect", "target":"child"}));
        for round in 0..3 {
            guard.begin_round(round);
            guard.observe(
                &inspect,
                &Ok(ToolResult::text(
                    true,
                    json!({
                        "actor_id":"child", "observed_status":"running", "message_count":4,
                        "last_event_at":round, "heartbeat":{"sequence":round},
                        "guidance":format!("running for {round} seconds"),
                    })
                    .to_string(),
                )),
                Some("SubAgent"),
            );
            assert_eq!(
                guard.finish_round(),
                if round == 2 {
                    vec!["child".to_string()]
                } else {
                    vec![]
                }
            );
        }
        for round in 3..9 {
            guard.begin_round(round);
            let paged = call(
                "SubAgent",
                json!({"intent":"inspect", "target":"child", "message":format!("{{\"view\":\"messages\",\"cursor\":\"page-{round}\"}}") }),
            );
            guard.observe(
                &paged,
                &Ok(ToolResult::text(
                    true,
                    json!({"actor_id":"child","message_count":round}).to_string(),
                )),
                Some("SubAgent"),
            );
            assert!(
                guard.finish_round().is_empty(),
                "new evidence/pages must remain readable"
            );
        }
    }

    #[test]
    fn child_inspection_wait_diagnostics_ignores_renewals_but_preserves_semantic_changes() {
        let inspect = call(
            "SubAgent",
            json!({"intent":"inspect", "target":"child", "message":"diagnostics"}),
        );
        for change in [
            None,
            Some(("/activation/attempt", json!(2))),
            Some(("/activation/status", json!("reclaimable"))),
            Some(("/leases/items/0/expired", json!(true))),
            Some(("/leases/items/0/epoch", json!(2))),
            Some(("/leases/items/0/failure_count", json!(1))),
            Some(("/queue/generation", json!(2))),
            Some(("/question/status", json!("pending"))),
            Some(("/permission/status", json!("pending"))),
        ] {
            let mut guard = ChildInspectionProgress::default();
            for round in 0..5 {
                let mut diagnostic = json!({
                    "actor_id":"child", "view":"diagnostics", "available":true,
                    "observed_status":"running",
                    "queue":{"available":true,"pending":0,"claimed":1,"generation":1},
                    "leases":{"available":true,"items":[{
                        "generation":1,"epoch":1,"expires_at":format!("expiry-{round}"),
                        "expired":false,"reclaim_count":0,"manual_retry_count":0,
                        "failure_count":0,"last_error_code":null,"retry_after":null,
                    }]},
                    "activation":{"available":true,"logical_state":"active",
                        "placement_class":"local_task","directory_revision":round,
                        "attempt":1,"status":"running"},
                    "dead_letters":{"available":true,"items":[]},"wait":null,
                    "question":{"status":"none"},"permission":{"available":true,"status":"none"},
                    "heartbeat":{"runner_observed":true,"last_event_at":round,"round_count":1},
                    "error":{"present":false},
                });
                if let Some((path, value)) = &change {
                    if round >= 2 {
                        *diagnostic.pointer_mut(path).unwrap() = value.clone();
                    }
                }
                guard.begin_round(round);
                guard.observe(
                    &inspect,
                    &Ok(ToolResult::text(true, diagnostic.to_string())),
                    Some("SubAgent"),
                );
                assert_eq!(
                    guard.finish_round(),
                    if round >= if change.is_some() { 4 } else { 2 } {
                        vec!["child".to_string()]
                    } else {
                        vec![]
                    },
                    "semantic change={change:?}, round={round}"
                );
            }
        }
    }

    #[test]
    fn child_inspection_wait_never_treats_failed_foreign_or_mixed_calls_as_a_quiet_batch() {
        let inspect = call("SubAgent", json!({"intent":"inspect", "target":"child"}));
        let output = Ok(ToolResult::text(
            true,
            json!({"actor_id":"child", "observed_status":"running"}).to_string(),
        ));
        let mut guard = ChildInspectionProgress::default();
        for round in 0..12 {
            guard.begin_round(round);
            guard.observe(&inspect, &output, Some("SubAgent"));
            match round % 4 {
                0 => guard.observe(&inspect, &Err("denied".into()), Some("SubAgent")),
                1 => guard.observe(&inspect, &output, Some("vendor::SubAgent")),
                2 => guard.observe(
                    &call("SubAgent", json!({"message":"continue work"})),
                    &output,
                    Some("SubAgent"),
                ),
                _ => guard.observe(
                    &call("session_control", json!({"action":"directory"})),
                    &output,
                    Some("session_control"),
                ),
            }
            assert!(guard.finish_round().is_empty());
        }
    }

    #[test]
    fn child_inspection_wait_alternating_targets_and_equivalent_selectors_cannot_refund_polling() {
        let mut guard = ChildInspectionProgress::default();
        for round in 0..7 {
            let target = ["a", "b", "c"][round % 3];
            let args = if round < 3 {
                json!({"intent":"inspect","target":target})
            } else {
                json!({"intent":"inspect","target":target,"message":"overview"})
            };
            guard.begin_round(round);
            guard.observe(
                &call("SubAgent", args),
                &Ok(ToolResult::text(
                    true,
                    json!({
                        "actor_id":target,"observed_status":"running"
                    })
                    .to_string(),
                )),
                Some("SubAgent"),
            );
            assert_eq!(
                guard.finish_round(),
                if round == 6 {
                    vec!["a".to_string(), "b".to_string(), "c".to_string()]
                } else {
                    vec![]
                }
            );
        }
    }
}
