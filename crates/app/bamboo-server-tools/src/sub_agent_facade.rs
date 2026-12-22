//! Compact Root → direct Child caller; the existing actions remain internal
//! compatibility routes. This module grants no placement or lifecycle authority.

#[cfg(test)]
mod wait_tests;

use bamboo_agent_core::tools::{ToolError, ToolOutcome, ToolResult};
use bamboo_domain::{
    is_matching_session_message, ActorSession, Message, ParentRequest, ReasoningEffort, Session,
    SessionKind, SessionMessageBody, SessionMessageEnvelope, SessionMessageId, SessionMessageKind,
    SessionMessageSource,
};
use bamboo_engine::session_app::child_session::{self, ChildSessionPort};
use bamboo_tools::permission::{PermissionReasonCode, PermissionType};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Value};
#[cfg(test)]
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    future::Future,
    pin::Pin,
};
use uuid::Uuid;

const MAX_RESULT_BYTES: usize = child_session::MAX_CHILD_RESULT_BYTES;
pub(super) use bamboo_domain::FULL_RESULT_WIRE_BYTES;
pub(super) const OBSERVATION_LIMIT_ERROR: &str =
    "SubAgent observation exceeds its limit; request a smaller history slice";
pub(super) const MODEL_NOT_ADMITTED_ERROR: &str =
    "The SubAgent model route is not admitted. Use intent=inspect with message=models to read configured references before retrying.";
#[cfg(test)]
const MAX_TREE_NODES: usize = 32;
#[cfg(test)]
const MAX_TREE_CURSOR_BYTES: usize = 128;
#[cfg(test)]
const MAX_TREE_DEPTH: u32 = 4;
const MAX_AUDIT_ROWS: usize = 8;
const AUDIT_SUBSYSTEM: &str = "direct_parent_permission_review";
const AUDIT_REQUEST: &str = "direct_parent_forced_permission_request_v1";
const AUDIT_TERMINAL: &str = "direct_parent_forced_permission_terminal_v1";

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Projection {
    Chat,
    Models,
    Overview,
    Diagnostics,
    Messages,
    Content,
    FullResult,
    Error,
    Tree,
    ForcedPermissionAudit,
    ParentRequestReply,
    ParentQuestionAsk,
    Cancel,
    Retry,
    Wait,
}

pub(super) struct NormalizedCall {
    pub args: Value,
    pub projection: Option<Projection>,
}

pub(super) fn finish_forwarded_wait(
    result: ToolResult,
    work: Value,
) -> Result<ToolOutcome, ToolError> {
    if let Ok(mut value) = serde_json::from_str::<Value>(&result.result) {
        if result.success && value["status"] == "work_available" {
            // The original bridge only acknowledged results for idle
            // Children. Those are the only IDs an older Host confirmed.
            if value.get("completed_targets").is_none() && value["reusable_targets"].is_array() {
                value["completed_targets"] = value["reusable_targets"].clone();
            }
            // Only this Worker knows its current plan.
            if work["status"] == "results_available" {
                copy_fields(&mut value, &work, &["status", "note"]);
                return bounded_result(result, value);
            }
            copy_fields(
                &mut value,
                &work,
                &[
                    "ready_task_ids",
                    "ready_count",
                    "blocked_task_ids",
                    "blocked_count",
                ],
            );
            return bounded_result(result, value);
        }
    }
    Ok(ToolOutcome::Completed(result))
}

/// A forwarded call has a new Host dispatch scope. Only the first eligible
/// occurrence in the Worker's original batch can carry its scheduling claim.
pub(super) fn forwarded_wait_checkpoint(actor_id: &str, call_id: &str) -> Option<SessionMessageId> {
    use bamboo_agent_core::tools::context::{
        assistant_tool_call_for_dispatch, claim_parent_work_offer,
    };
    let (message_id, raw) = assistant_tool_call_for_dispatch(actor_id, call_id, "SubAgent")?;
    let original = normalize(bamboo_agent_core::tools::parse_tool_args_best_effort(&raw).0).ok()?;
    if original.projection != Some(Projection::Wait)
        || original.args.get("child_session_ids").is_some()
    {
        return None;
    }
    let message_id = SessionMessageId::parse(message_id.as_ref()).ok()?;
    claim_parent_work_offer(actor_id).then_some(message_id)
}

#[derive(Deserialize, Default, PartialEq)]
#[serde(rename_all = "snake_case")]
enum Intent {
    #[default]
    Chat,
    Inspect,
    Control,
    AskParent,
    Wait,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FacadeArgs {
    #[serde(default)]
    intent: Intent,
    until: Option<bamboo_domain::ConditionWait>,
    write_paths: Option<Vec<String>>,
    max_total_secs: Option<std::num::NonZeroU32>,
    target: Option<String>,
    role: Option<String>,
    model: Option<String>,
    reasoning_effort: Option<ReasoningEffort>,
    message: Option<String>,
    reply_to: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct InspectionQuery {
    view: Option<String>,
    cursor: Option<String>,
    message_id: Option<String>,
}

fn invalid(message: &'static str) -> ToolError {
    ToolError::InvalidArguments(message.into())
}

const WAIT_TARGET_HINT: &str = "SubAgent wait target must be an available direct Child. For commands, use write_stdin with the session_id from exec_command.";

fn delivery_schema() -> Value {
    let source = json!({
        "type":"object","additionalProperties":false,"required":["provider"],
        "properties":{
            "provider":{"type":"string","enum":["github","gitlab","ticket"],"description":"Choose an available observation source."},
            "instance":{"type":"string","description":"Configured GitLab hostname with any explicit port and prefix. No scheme, token or URL."},
            "project_id":{"type":"integer","minimum":1,"description":"GitLab target project ID. The condition target is the project-local IID."},
            "artifact_sha256":{"type":"string","description":"Optional required deployment digest. A GitLab job or SHA alone cannot attest it, so the requirement remains open."},
            "environment_id":{"type":"integer","minimum":1,"description":"Only for deployment_succeeded. Use the deployment ID as target."},
            "fork":{"type":"object","additionalProperties":false,"required":["project_id","repository"],"properties":{
                "project_id":{"type":"integer","minimum":1},"repository":{"type":"string"}}},
            "submission":{"type":"string","description":"Exact Ticket submission identifier in your authorized scope."},
            "sha256":{"type":"string","description":"Managed artifact digest for artifact_verified or report_passed."},
            "report":{"type":"object","additionalProperties":false,"required":["head","tests"],"properties":{
                "head":{"type":"string"},"tests":{"type":"array","minItems":1,"maxItems":64,"items":{"type":"string"}}}}
        }
    });
    json!({"type":"object","additionalProperties":false,"required":["id","revision","source"],
    "description":"Task delivery. Use delivery=true, delivery_task, mode=all and one object per requirement. Existing requirements remain required.",
    "properties":{
        "id":{"type":"string","description":"Stable unique requirement ID within the task."},
        "revision":{"type":"integer","minimum":1,"description":"Start at 1. Advance by one to recheck or bind a new revision without dropping conditions."},
        "background":{"type":"boolean","description":"True returns immediately and observes independently until the deadline. Use target unbound with no head to reserve a change before its number exists."},
        "source":source
    }})
}
pub(super) fn parameters_schema() -> Value {
    let condition_kinds = [
        "task_ready",
        "task_completed",
        "child_completed",
        "worker_changed",
        "ticket_accepted",
        "ticket_changed",
        "approval_resolved",
        "question_answered",
        "pr_created",
        "ci_passed",
        "review_passed",
        "pr_merged",
        "issue_closed",
        "change_created",
        "checks_passed",
        "change_merged",
        "deployment_succeeded",
        "artifact_verified",
        "report_passed",
    ];
    json!({
        "type": "object", "additionalProperties": false,
        "properties": {
            "until":{"type":"object","additionalProperties":false,"required":["conditions","deadline_ms"],
                "description":"Root wait only. Omit target. The Host observes without model polling. Use delivery=true and all for required outcomes. PR / MR conditions need the authorized checkout, exact head SHA and target branch. Set delivery_v3.background to continue other work while observing changes. A reported approval must cover the current revision. Keep additional user requirements separate. Ticket and approval targets require board authority. Copy ticket_changed or worker_changed from inspect. Mode any also returns on revoked targets. Reinspect current results before waiting again. Only acceptance verifies Ticket delivery.",
                "properties":{"delivery_v3":delivery_schema(),"mode":{"type":"string","enum":["any","all","quorum"]},"quorum":{"type":"integer","minimum":1,"maximum":8},"delivery":{"type":"boolean"},"delivery_task":{"type":"string","description":"Bind each delivery=true requirement to an existing task ID. Earlier commitments stay open until verified."},"checkout":{"type":"string","description":"Optional workspace-relative Git checkout for delivery_task."},"repository":{"type":"string","description":"Target repository path, including GitLab subgroups"},"head":{"type":"string"},"base":{"type":"string"},
                    "deadline_ms":{"type":"integer","minimum":1000,"maximum":21600000},
                    "conditions":{"type":"array","minItems":1,"maxItems":8,"items":{"type":"object","additionalProperties":false,"required":["kind","target"],
                        "properties":{"target":{"type":"string","maxLength":256},"kind":{"type":"string","enum":condition_kinds}}}}}},
            "max_total_secs":{"type":"integer","minimum":1,"maximum":u32::MAX,"description":"Optional total seconds per run for a new local Bamboo chat Worker only. Can shorten the Host limit. Omit to keep the current limit. Does not change idle timeout."},
            "write_paths":{"type":"array","minItems":1,"maxItems":16,"items":{"type":"string","maxLength":512},"description":"For a new chat Worker, declare known workspace-relative write paths. Overlaps defer launch. This gives no new permissions."},
            "intent": {"type":"string", "enum":["chat","inspect","control","ask_parent","wait"], "description":"Defaults to chat. wait observes an exact direct Child. Omit target to wait for all active children; omit message, role, model and reply_to. ask_parent is Child-only and uses message as a bounded clarification question; it suspends until the canonical direct parent replies."},
            "target": {"type":"string", "description":"Logical Child ActorId returned by this tool. For commands, use write_stdin with the session_id from exec_command. Omit for chat to create a durable child, or inspect to request a tree scoped to this session. Root sees its full tree; an active Child with a Host canonical tree route sees only its owned subtree. The forced permission audit remains Root-only."},
            "role": {
                "type": "string",
                "description": concat!(
                    "Only chat without target: select a named profile. Defaults include explorer (investigation), ",
                    "implementer (bounded implementation), and reviewer (independent review). ",
                    "Roles can use shell tools when permitted by the runtime. Use implementer for file edits. Give the child the relevant files and evidence. ",
                    "Project overrides Global, then the builtin default. Omit for worker (no builtin role is implicitly selected). ",
                    "Invalid or duplicate known catalog entries fail closed. The selected profile freezes its model, prompt, and read-only/tool posture. ",
                    "Keep assignments within the tools the runtime exposes to the child. Role cannot change an existing target."
                )
            },
            "model": {"type":"string", "maxLength":256, "description":"Only chat creating a new Worker on the built-in Bamboo runtime, without target, role or reply_to. Use an exact configured provider:model from intent=inspect, message=models. Unavailable and profile-managed routes fail before launch."},
            "reasoning_effort": {"type":"string", "enum":["none","low","medium","high","xhigh","max"], "description":"Optional reasoning effort for a new Worker with an explicit model."},
            "message": {"type":"string", "description":"Chat: complete natural-language task or correction. Inspect without target: models for the locally admitted provider:model catalog, tree, a JSON {view:tree,cursor} page request, or forced_permission_audit (Root-only read-only audit). Inspect with target: overview, diagnostics, messages, message, result, error, or a JSON query for pagination. For a truncated Child answer, pass its inspect object unchanged to read full_result once (up to 32 KiB of original text). Creation and overview model fields describe stored Session selection. Pass next_cursor unchanged with the same view; do not decode or edit it. Only view=message accepts message_id. Supply it when starting a read without a cursor. With a cursor, it is optional and must match if supplied. Omit message_id for view=result. Control: cancel or retry. No host, physical worker, or mailbox identifiers."},
            "reply_to": {"type":"string", "description":"Exact pending direct-parent ParentRequest id. For forced permission use message exactly approve_once or deny; for a clarification use message as a bounded answer. Omit target and role. The Host checks the canonical request kind and deadline."}
        }
    })
}

pub(super) fn description() -> &'static str {
    "Delegate bounded work to a durable child ActorId. Ordinary executing Sessions use it for parallel or context-heavy tasks and handle simple tasks directly. A trusted Supervisor delegates execution, including simple implementation tasks; necessary dedicated read-only acquisition and orchestration remain with the Supervisor. If a suitable authorized worker is unavailable, report the recoverable blocker without self-execution or repeated unchanged delegation. A child uses only the tools and permissions exposed to it by the runtime. When useful, authorize bounded nested delegation in the Worker assignment so it can split its own independent work. With default chat intent, message is the full assignment: omit target to create, include target to correct or continue. A follow-up returns its delivery receipt while the parent continues. Use intent=wait when you need the result. New compact children share this Session's selected workspace/worktree; an unavailable or policy-redirected parent workspace blocks creation. Independent Root creation and choosing another checkout require their separate authorized Host route. role=explorer, implementer, reviewer, or a catalog name applies only on creation; omitted role is worker. A fresh Worker on the built-in Bamboo runtime with no named profile may select an exact model=provider:model and optional reasoning_effort. Use intent=inspect with message=models to read locally admitted configured references. Creation receipts and overview expose stored model_ref and reasoning_effort. Completed inference requires its own runtime evidence. Do not drop an explicitly requested model after a route rejection. intent=inspect shows the tree without target (Root full tree; Host-routed Child its owned subtree) or target overview, diagnostics, messages, message, result, or error. Paginate with the same view and the exact unchanged next_cursor in a JSON message; do not decode or edit cursors. Only view=message accepts message_id. Supply it when starting a read without a cursor. With a cursor, it is optional and must match if supplied. Omit message_id for view=result. Changed trees reject stale cursors. intent=wait uses target for one direct Child, or omits target to wait for all active children. Omit message, role, model and reply_to. It reuses the native durable wait: each completion resumes this parent while unfinished children remain tracked; already finished children return immediately. Use write_stdin with the session_id from exec_command to check, wait for or stop a command. Advance independent work before waiting for a required result. A writable Root can use intent=wait with until for durable conditions. The Host tracks delegated Project Workers. For explicit waits use wait_condition from the Manager session list. Use mode=any to wake on the first change, then inspect the affected sessions. Only authorized Supervisor or Project Manager sessions can observe ticket_accepted, approval_resolved and question_answered. The latter two observe Ticket requests only. Inspect the decision after waking, including denials. Use delivery=true with every required outcome before reporting completion. Never infer delivery from a finished run or reuse CI or review evidence from an old head. After partial progress, untargeted wait may return work_available for ready Tasks or results_available for review without a plan, once per new outcome or newly ready Task. failed_targets need inspection. Only reusable_targets lists possible follow-ups. Use assignments for distinct task-to-worker suggestions. A null target needs another eligible Worker. Repeat wait to suspend. Use Work records and result inspection after waking instead of repeated unchanged inspection. intent=control uses target and message=cancel or retry. Children use intent=ask_parent with a bounded question in message. Direct parents answer an exact pending ParentRequest using reply_to and message, omitting target and role; forced permission accepts only approve_once or deny. Host verifies kind, direct-parent lineage, Project, and deadline. Root audit: intent=inspect, message=forced_permission_audit. Runtime handles activation and waiting; never pass physical worker or mailbox ids."
}

/// Must run before launch-owner classification. Only legacy calls retain the
/// previous missing-action → create behavior.
pub(super) fn normalize(mut args: Value) -> Result<NormalizedCall, ToolError> {
    if !args.is_object() {
        return Err(invalid("SubAgent arguments must be an object"));
    }
    if args.get("action").and_then(Value::as_str) == Some("list") {
        return Err(invalid(
            "SubAgent action=list has been removed. Use session_control directory for managed Sessions or SubAgent intent=inspect for a paged child view.",
        ));
    }
    let compact_fields = ["intent", "target", "role", "reply_to"]
        .iter()
        .any(|key| args.get(key).is_some());
    if args.get("action").is_some() || (!compact_fields && args.get("prompt").is_some()) {
        if args.get("max_total_secs").is_some() {
            return Err(invalid("max_total_secs requires a new compact chat"));
        }
        if compact_fields {
            return Err(invalid(
                "Do not combine compact and legacy SubAgent arguments",
            ));
        }
        return Ok(NormalizedCall {
            args,
            projection: None,
        });
    }
    // Some compatible providers materialize unused optional fields as empty
    // strings or null. Treat only these exact sentinels as omission before
    // choosing a route; non-empty identifiers still require canonical checks.
    // Keep the legacy/compact conflict check above on the original input.
    let object = args.as_object_mut().expect("object checked above");
    for field in ["target", "role", "reply_to", "model", "reasoning_effort"] {
        if object
            .get(field)
            .is_some_and(|value| value.is_null() || value.as_str() == Some(""))
        {
            object.remove(field);
        }
    }
    let has_role = args.get("role").is_some();
    let has_target = args.get("target").is_some();
    let has_reply_to = args.get("reply_to").is_some();
    if args.get("max_total_secs").is_some_and(Value::is_null) {
        return Err(invalid(
            "max_total_secs must be a positive integer in seconds",
        ));
    }
    let parsed: FacadeArgs =
        serde_json::from_value(args).map_err(|_| invalid("Invalid compact SubAgent arguments"))?;
    if let Some(wait) = &parsed.until {
        if parsed.intent != Intent::Wait || has_target {
            return Err(invalid("until requires wait without a separate target"));
        }
        // Keep persisted process waits readable, but never admit a new one from the model.
        use bamboo_domain::{ConditionKind, DeliverySource};
        if wait.conditions.iter().any(|condition| {
            matches!(
                condition.kind,
                ConditionKind::ProcessExited | ConditionKind::ProcessSucceeded
            )
        }) || matches!(wait.source(), Some(DeliverySource::Host {}))
        {
            return Err(invalid(
                "For commands, use write_stdin with the session_id from exec_command to check output, wait or stop.",
            ));
        }
        bamboo_orchestration::conditions::validate(wait).map_err(invalid)?;
    }
    if parsed.max_total_secs.is_some()
        && (parsed.intent != Intent::Chat || has_target || has_reply_to)
    {
        return Err(invalid("max_total_secs requires a new local chat Worker"));
    }
    if let Some(paths) = &parsed.write_paths {
        if parsed.intent != Intent::Chat || has_target || has_reply_to {
            return Err(invalid("write_paths is only for new chat Workers"));
        }
        bamboo_orchestration::write_scope::validate(paths).map_err(invalid)?;
    }
    if parsed.model.is_some() || parsed.reasoning_effort.is_some() {
        if parsed.intent != Intent::Chat || has_target || has_role || has_reply_to {
            return Err(invalid(
                "model selection is only available for a fresh Worker with no role",
            ));
        }
        let model = parsed
            .model
            .as_deref()
            .ok_or_else(|| invalid("reasoning_effort requires model"))?;
        if model.len() > 256
            || model.chars().any(char::is_control)
            || !model.split_once(':').is_some_and(|(provider, model)| {
                !provider.is_empty()
                    && provider.trim() == provider
                    && !model.is_empty()
                    && model.trim() == model
            })
        {
            return Err(invalid("model must be an exact provider:model reference"));
        }
    }
    if has_reply_to {
        if parsed.intent != Intent::Chat || has_target || has_role {
            return Err(invalid(
                "ParentRequest reply requires chat intent and omits target and role",
            ));
        }
        let request = parsed
            .reply_to
            .as_deref()
            .and_then(|id| SessionMessageId::parse(id).ok())
            .ok_or_else(|| invalid("reply_to must be an exact ParentRequest id"))?;
        let message = parsed
            .message
            .as_deref()
            .ok_or_else(|| invalid("ParentRequest reply requires message"))?;
        crate::parent_request_reply::validate_parent_answer_input(message).map_err(invalid)?;
        return Ok(NormalizedCall {
            args: json!({"reply_to":request.as_str(), "message":message}),
            projection: Some(Projection::ParentRequestReply),
        });
    }
    if has_role {
        if parsed.intent != Intent::Chat || parsed.target.is_some() {
            return Err(invalid(
                "role can only select a new child; it cannot rebind target",
            ));
        }
        let role = parsed
            .role
            .as_deref()
            .ok_or_else(|| invalid("role must be an exact non-empty catalog name"))?;
        if role.trim().is_empty() || role.trim() != role || role.len() > 128 {
            return Err(invalid("role must be an exact non-empty catalog name"));
        }
    }
    if parsed.target.as_ref().is_some_and(|target| {
        target.trim().is_empty() || target.trim() != target || target.len() > 128
    }) {
        return Err(invalid("target must be an exact logical Child ActorId"));
    }
    let (args, projection) = match parsed.intent {
        Intent::Wait => {
            if parsed
                .message
                .as_deref()
                .is_some_and(|message| !message.is_empty())
            {
                return Err(invalid("wait does not accept a message"));
            }
            let mut args = json!({"action":"wait", "wait_for":"all"});
            if let Some(wait) = parsed.until {
                args["until"] = json!(wait)
            }
            if let Some(target) = parsed.target {
                args["child_session_ids"] = json!([target]);
            }
            (args, Projection::Wait)
        }
        Intent::AskParent => {
            if has_target || has_role {
                return Err(invalid("ask_parent requires omitted target and role"));
            }
            let question = parsed
                .message
                .as_deref()
                .ok_or_else(|| invalid("ask_parent requires message"))?;
            if question.trim().is_empty()
                || question.len() > bamboo_domain::PARENT_QUESTION_TEXT_MAX_BYTES
                || question.contains('\0')
            {
                return Err(invalid("ask_parent requires a bounded non-empty question"));
            }
            (json!({"question":question}), Projection::ParentQuestionAsk)
        }
        Intent::Chat => {
            let message = parsed
                .message
                .filter(|message| !message.trim().is_empty())
                .ok_or_else(|| invalid("chat requires a non-empty complete message"))?;
            let args = if let Some(target) = parsed.target {
                json!({"action":"send_message", "child_session_id":target, "message":message})
            } else {
                let title: String = message
                    .lines()
                    .find(|line| !line.trim().is_empty())
                    .unwrap_or("Delegated task")
                    .trim()
                    .chars()
                    .take(80)
                    .collect();
                let mut create = json!({"action":"create", "title":title,
                    "responsibility":"Carry out the delegated task in the complete message.",
                    "prompt":message, "subagent_type":parsed.role.unwrap_or_else(|| "worker".into())});
                if let Some(seconds) = parsed.max_total_secs {
                    create["max_total_secs"] = json!(seconds);
                }
                if let Some(paths) = parsed.write_paths {
                    create["write_paths"] = json!(paths);
                }
                if let Some(model) = parsed.model {
                    create["model"] = json!(model);
                }
                if let Some(effort) = parsed.reasoning_effort {
                    create["reasoning_effort"] = json!(effort);
                }
                create
            };
            (args, Projection::Chat)
        }
        Intent::Inspect => {
            let Some(target) = parsed.target else {
                if parsed.message.as_deref() == Some("models") {
                    return Ok(NormalizedCall {
                        args: json!({"action":"list_models"}),
                        projection: Some(Projection::Models),
                    });
                }
                if parsed.message.as_deref() == Some("forced_permission_audit") {
                    if has_target {
                        return Err(invalid("forced_permission_audit requires omitted target"));
                    }
                    return Ok(NormalizedCall {
                        args: json!({}),
                        projection: Some(Projection::ForcedPermissionAudit),
                    });
                }
                let cursor = match parsed.message.as_deref() {
                    None | Some("tree") => None,
                    Some(message) if message.trim().is_empty() => None,
                    Some(message) if message.starts_with('{') && message.len() <= 4096 => {
                        let query: InspectionQuery = serde_json::from_str(message)
                            .map_err(|_| invalid("Invalid tree inspection query"))?;
                        if query.view.as_deref() != Some("tree") || query.message_id.is_some() {
                            return Err(invalid("Invalid tree inspection query"));
                        }
                        query.cursor
                    }
                    _ => return Err(invalid(
                        "inspect without target accepts models, tree or forced_permission_audit",
                    )),
                };
                if cursor.as_ref().is_some_and(|cursor| cursor.is_empty()) {
                    return Err(invalid("Invalid tree inspection cursor"));
                }
                let mut args = json!({});
                if let Some(cursor) = cursor {
                    args["cursor"] = json!(cursor);
                }
                return Ok(NormalizedCall {
                    args,
                    projection: Some(Projection::Tree),
                });
            };
            let message = parsed.message.as_deref().unwrap_or("overview").trim();
            let query = if message.starts_with('{') {
                if message.len() > 4096 {
                    return Err(invalid("inspection query exceeds its limit"));
                }
                serde_json::from_str::<InspectionQuery>(message)
                    .map_err(|_| invalid("Invalid inspection query"))?
            } else {
                InspectionQuery {
                    view: Some(message.into()),
                    ..Default::default()
                }
            };
            let view = query.view.as_deref().unwrap_or("overview");
            let projection = match view {
                "overview" => Projection::Overview,
                "diagnostics" => Projection::Diagnostics,
                "messages" => Projection::Messages,
                "message" | "result" => Projection::Content,
                "full_result" if query.cursor.is_some() && query.message_id.is_none() =>
                    Projection::FullResult,
                "full_result" => return Err(invalid("full_result requires the supplied cursor and no message_id")),
                "error" => Projection::Error,
                _ => return Err(invalid(
                    "inspect supports overview, diagnostics, messages, message, result, full_result, or error",
                )),
            };
            if projection == Projection::Diagnostics
                && (query.cursor.is_some() || query.message_id.is_some())
            {
                return Err(invalid(
                    "diagnostics does not accept a cursor or message_id",
                ));
            }
            let mut args = json!({"action":"get", "child_session_id":target, "view":view});
            if let Some(cursor) = query.cursor {
                args["cursor"] = json!(cursor);
            }
            if let Some(message_id) = query.message_id {
                args["message_id"] = json!(message_id);
            }
            match projection {
                Projection::Messages => args["limit"] = json!(1),
                Projection::Content => args["max_bytes"] = json!(4096),
                Projection::Error => args["max_bytes"] = json!(512),
                _ => {}
            }
            (args, projection)
        }
        Intent::Control => {
            let target = parsed
                .target
                .ok_or_else(|| invalid("control requires target"))?;
            let action = match parsed.message.as_deref().map(str::trim) {
                Some("cancel") => "cancel",
                Some("retry") => "run",
                _ => {
                    return Err(invalid(
                        "control supports cancel or retry; use chat for corrections",
                    ))
                }
            };
            (
                json!({"action":action, "child_session_id":target}),
                if action == "cancel" {
                    Projection::Cancel
                } else {
                    Projection::Retry
                },
            )
        }
    };
    Ok(NormalizedCall {
        args,
        projection: Some(projection),
    })
}

fn observed_status(raw: &Value) -> &'static str {
    match raw.as_str() {
        Some("created") => "created",
        Some("pending") => "pending",
        Some("queued") => "queued",
        Some("running") => "running",
        Some("running_in_background") => "running_in_background",
        Some("already_running") => "already_running",
        Some("completed") => "completed",
        Some("error") => "error",
        Some("timeout") => "timeout",
        Some("cancelled") => "cancelled",
        Some("message_delivered_live") => "message_delivered_live",
        Some("message_queued") => "message_queued",
        Some("already_delivered") => "already_delivered",
        Some("activation_pending") => "activation_pending",
        Some("activation_retry_required") => "activation_retry_required",
        _ => "unknown",
    }
}

fn copy_fields(output: &mut Value, input: &Value, fields: &[&str]) {
    for field in fields {
        if let Some(value) = input.get(field) {
            output[*field] = value.clone();
        }
    }
}

fn project(projection: Projection, input: &Value) -> Value {
    let mut output = json!({"actor_id":input["child_session_id"]});
    match projection {
        Projection::Wait => {
            // Keep this observation bounded even when the existing native
            // wait covers many children. Child identities are already owned
            // by the caller; no transcript or physical runtime is exposed.
            output = json!({
                "status": input["status"],
                "waiting_on": input["waiting_on"].as_u64().unwrap_or(0),
                "already_terminal_count": input["already_terminal_child_ids"]
                    .as_array().map_or(0, Vec::len),
            });
            copy_fields(&mut output, input, &["wait_for"]);
            if input["status"] == "work_available" || input["status"] == "results_available" {
                copy_fields(
                    &mut output,
                    input,
                    &[
                        "completed_targets",
                        "failed_targets",
                        "newly_ready",
                        "reusable_targets",
                        "worker_matches",
                        "assignments",
                        "active_count",
                        "note",
                    ],
                );
            }
            if input["status"] == "work_available" {
                copy_fields(
                    &mut output,
                    input,
                    &[
                        "ready_task_ids",
                        "ready_count",
                        "blocked_task_ids",
                        "blocked_count",
                    ],
                );
            }
        }
        Projection::Models => {
            let providers: Vec<Value> = input["providers"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|provider| {
                    json!({"provider":provider["provider"], "models":provider["models"],
                        "has_listing_error":!provider["error"].is_null()})
                })
                .collect();
            output = json!({"default_provider":input["default_provider"], "providers":providers});
        }
        Projection::Chat | Projection::Cancel | Projection::Retry => {
            let status = if input["status"] == "already_terminal" {
                &input["last_run_status"]
            } else {
                &input["status"]
            };
            output["observed_status"] = json!(observed_status(status));
            copy_fields(
                &mut output,
                input,
                &[
                    "message_count",
                    "messages_removed",
                    "model",
                    "model_ref",
                    "reasoning_effort",
                ],
            );
            if let Some(id) = input.get("message_id") {
                output["delivery_message_id"] = id.clone();
                if projection == Projection::Chat {
                    let cleanup = &input["parent_wait_cleanup"];
                    if let (
                        Some(generation),
                        Some("unconfirmed"),
                        Some(
                            code @ ("parent_wait_rollback_failed"
                            | "parent_wait_confirmation_failed"
                            | "previous_delivery_wait_unconfirmed"),
                        ),
                    ) = (
                        input["inbox_generation"].as_u64(),
                        cleanup["status"].as_str(),
                        cleanup["code"].as_str(),
                    ) {
                        output["inbox_generation"] = json!(generation);
                        output["parent_wait_cleanup"] = json!({
                            "status": "unconfirmed",
                            "code": code,
                        });
                    }
                }
            }
            let diagnostic = match input["status"].as_str() {
                Some("activation_pending") => Some("Input is durable; activation is pending."),
                Some("activation_retry_required") => Some("Input is durable; activation authorization is unconfirmed. Inspect before sending more work."),
                _ => None,
            };
            if let Some(diagnostic) = diagnostic {
                output["diagnostic"] = json!(diagnostic);
            }
        }
        Projection::Overview => {
            output["observed_status"] = json!(observed_status(&input["last_run_status"]));
            copy_fields(
                &mut output,
                input,
                &[
                    "title",
                    "model",
                    "model_ref",
                    "reasoning_effort",
                    "message_count",
                    "is_running",
                    "has_pending_injected_messages",
                    "runner_started_at",
                    "runner_completed_at",
                    "last_event_at",
                    "round_count",
                    "last_tool_name",
                    "last_tool_phase",
                    "intervention",
                    "next_action",
                ],
            );
            output["has_error"] = json!(input["last_run_error"]
                .as_str()
                .is_some_and(|error| !error.is_empty()));
        }
        Projection::Diagnostics => {
            copy_fields(
                &mut output,
                input,
                &[
                    "view",
                    "available",
                    "observed_status",
                    "queue",
                    "leases",
                    "dead_letters",
                    "activation",
                    "wait",
                    "question",
                    "permission",
                    "heartbeat",
                    "error",
                    "reason",
                ],
            );
        }
        Projection::Messages => {
            copy_fields(
                &mut output,
                input,
                &["view", "snapshot_message_count", "next_cursor"],
            );
            output["messages"] = json!(input["messages"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|message| {
                    let mut preview = json!({});
                    copy_fields(
                        &mut preview,
                        message,
                        &[
                            "index",
                            "message_id",
                            "role",
                            "content_preview",
                            "content_utf8_bytes",
                            "content_complete",
                        ],
                    );
                    preview
                })
                .collect::<Vec<_>>());
        }
        Projection::Content => {
            copy_fields(
                &mut output,
                input,
                &[
                    "view",
                    "available",
                    "message_id",
                    "message_index",
                    "role",
                    "current_run_final",
                    "content_utf8_bytes",
                    "byte_start",
                    "byte_end",
                    "text",
                    "next_cursor",
                ],
            );
            if input.get("last_run_status").is_some() {
                output["observed_status"] = json!(observed_status(&input["last_run_status"]));
            }
        }
        Projection::FullResult => {
            output = json!({});
            copy_fields(
                &mut output,
                input,
                &[
                    "view",
                    "version",
                    "available",
                    "reason",
                    "text",
                    "content_utf8_bytes",
                    "truncated",
                    "result_sha256",
                    "child_status",
                ],
            );
        }
        Projection::Error => {
            output["has_error"] =
                json!(input["content_utf8_bytes"].as_u64().unwrap_or_default() > 0);
            output["diagnostic"] = json!("Check the child's observed status; detailed execution errors remain available to the authenticated inspector.");
        }
        Projection::Tree
        | Projection::ForcedPermissionAudit
        | Projection::ParentRequestReply
        | Projection::ParentQuestionAsk => {
            unreachable!("direct inspections are read and projected separately")
        }
    }
    // Preserve only the exact existing runtime wait signal. Dropping it would
    // change retry/idle-message coordination even though its display is compact.
    if input["runtime_control"] == "waiting_for_children" {
        output["runtime_control"] = json!("waiting_for_children");
        output["wait_for"] = json!("all");
    }
    output
}

fn bounded_result(result: ToolResult, value: Value) -> Result<ToolOutcome, ToolError> {
    bounded_result_with_limit(result, value, MAX_RESULT_BYTES)
}

fn bounded_result_with_limit(
    mut result: ToolResult,
    value: Value,
    limit: usize,
) -> Result<ToolOutcome, ToolError> {
    result.result = value.to_string();
    result.images.clear();
    if serde_json::to_vec(&result).map_or(true, |bytes| bytes.len() > limit) {
        return Err(invalid(OBSERVATION_LIMIT_ERROR));
    }
    Ok(ToolOutcome::Completed(result))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ForcedAuditData {
    version: u8,
    child_session_id: String,
    child_created_at: DateTime<Utc>,
    parent_session_id: String,
    parent_created_at: DateTime<Utc>,
    root_session_id: String,
    project_id: Option<String>,
    request_id: String,
    request_generation: String,
    operation_digest: String,
    policy_revision: u64,
    reason: PermissionReasonCode,
    tool: String,
    permission: PermissionType,
    resource: String,
    live: Value,
    lineage: Vec<ActorSession>,
    #[serde(default)]
    parent_request: Option<ParentRequest>,
}

struct ForcedAuditMarker {
    envelope_id: String,
    child: ActorSession,
    display: String,
}

fn invalid_audit() -> ToolError {
    ToolError::Execution("The forced permission audit has an invalid canonical proof".into())
}

fn forced_audit_marker(
    message: &Message,
    root: &Session,
    root_actor: &ActorSession,
) -> Result<Option<ForcedAuditMarker>, ToolError> {
    let Some(marker) = message
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.get("session_message"))
    else {
        return Ok(None);
    };
    let subsystem = marker.pointer("/source/subsystem").and_then(Value::as_str);
    let instruction = marker.pointer("/body/instruction").and_then(Value::as_str);
    if subsystem == Some(AUDIT_SUBSYSTEM) && instruction == Some(AUDIT_TERMINAL) {
        return Ok(None);
    }
    if subsystem != Some(AUDIT_SUBSYSTEM) && instruction != Some(AUDIT_REQUEST) {
        return Ok(None);
    }
    if subsystem != Some(AUDIT_SUBSYSTEM) || instruction != Some(AUDIT_REQUEST) {
        return Err(invalid_audit());
    }
    let envelope: SessionMessageEnvelope =
        serde_json::from_value(marker.clone()).map_err(|_| invalid_audit())?;
    if envelope.source
        != (SessionMessageSource::Runtime {
            subsystem: AUDIT_SUBSYSTEM.into(),
        })
        || envelope.kind != SessionMessageKind::RuntimeInstruction
        || envelope.target_session_id != root.id
        || envelope.thread_id.is_some()
        || envelope.in_reply_to.is_some()
        || envelope.attempt.is_some()
        || envelope.correlation_id.is_some()
    {
        return Err(invalid_audit());
    }
    let SessionMessageBody::RuntimeInstruction(instruction) = &envelope.body else {
        return Err(invalid_audit());
    };
    if instruction.instruction != AUDIT_REQUEST {
        return Err(invalid_audit());
    }
    let raw_data = instruction.data.as_ref().ok_or_else(invalid_audit)?;
    if !raw_data
        .as_object()
        .is_some_and(|object| object.contains_key("project_id"))
    {
        return Err(invalid_audit());
    }
    let data: ForcedAuditData =
        serde_json::from_value(raw_data.clone()).map_err(|_| invalid_audit())?;
    // Older durable audits have no typed ParentRequest. New ones must carry a
    // proof that matches the complete canonical envelope, not merely a field
    // accepted by the audit projection's strict decoder.
    if raw_data.get("parent_request").is_some() {
        let typed = data.parent_request.as_ref().ok_or_else(invalid_audit)?;
        if ParentRequest::from_forced_permission_envelope(&envelope).as_ref() != Some(typed) {
            return Err(invalid_audit());
        }
    }
    let generation = Uuid::parse_str(&data.request_generation).map_err(|_| invalid_audit())?;
    let digest = data
        .operation_digest
        .strip_prefix("stable-")
        .ok_or_else(invalid_audit)?;
    if data.version != 1
        || data.parent_session_id != root.id
        || data.parent_created_at != root.created_at
        || data.root_session_id != root.id
        || data.project_id != root_actor.project_id
        || data.child_session_id == root.id
        || data.request_id.trim().is_empty()
        || data.request_id.len() > 256
        || generation.to_string() != data.request_generation
        || digest.len() != 64
        || !digest.bytes().all(|byte| byte.is_ascii_hexdigit())
        || !matches!(
            data.reason,
            PermissionReasonCode::HardDangerous | PermissionReasonCode::ConfiguredAlwaysAsk
        )
        || data.tool.chars().count() > 128
        || data.resource.chars().count() > 800
        || !data.live.is_object()
        || data.lineage.len() != 2
        || data.lineage[1].project_id != root_actor.project_id
        || !data.lineage[1].matches_session(root)
    {
        return Err(invalid_audit());
    }
    let child = &data.lineage[0];
    if child.actor_id != data.child_session_id
        || child.session_created_at != data.child_created_at
        || child.parent_actor_id.as_deref() != Some(root.id.as_str())
        || child.root_actor_id != root.id
        || child.project_id != root_actor.project_id
        || child.spawn_depth != 1
        || child.session_created_at < root.created_at
    {
        return Err(invalid_audit());
    }
    let expected_id = SessionMessageId::stable(
        "direct-parent-forced-approval-v1",
        &json!({"child":child.actor_id, "birth":child.session_created_at,
            "parent":root.id, "parent_birth":root.created_at,
            "generation":data.request_generation}),
    );
    if envelope.id != expected_id {
        return Err(invalid_audit());
    }
    let redact_resource = data.tool.eq_ignore_ascii_case("Bash")
        || !matches!(
            data.permission,
            PermissionType::WriteFile | PermissionType::DeleteOperation
        )
        || data.resource.contains("://");
    if redact_resource && data.resource != "[redacted]" {
        return Err(invalid_audit());
    }
    let display = format!(
        "Child {} asks to use {} ({}) on {}. Direct parent: reply SubAgent(reply_to=\"{}\", message=\"approve_once\") or message=\"deny\" by deadline. No grant.",
        data.child_session_id, data.tool, data.permission.description(), data.resource, envelope.id
    );
    // Already persisted audit messages use the earlier exact display text.
    // Accept both canonical spellings without trusting arbitrary transcript text.
    let legacy_display = format!(
        "Child {} requests a forced permission decision. Tool: {}; permission: {}; resource: {}. This request is an audit record, not a grant or an instruction to bypass policy.",
        data.child_session_id, data.tool, data.permission.description(), data.resource
    );
    let content = instruction.content.as_ref().ok_or_else(invalid_audit)?;
    let provider = instruction
        .provider_message
        .as_ref()
        .ok_or_else(invalid_audit)?;
    if (content.text != display && content.text != legacy_display)
        || !content.parts.is_empty()
        || provider.content != *content
        || !provider.metadata.is_empty()
        || !provider.never_compress
        || !is_matching_session_message(message, &envelope)
        || serde_json::to_value(message).map_err(|_| invalid_audit())?
            != serde_json::to_value(
                envelope
                    .to_provider_message()
                    .map_err(|_| invalid_audit())?,
            )
            .map_err(|_| invalid_audit())?
    {
        return Err(invalid_audit());
    }
    let _ = data.policy_revision;
    Ok(Some(ForcedAuditMarker {
        envelope_id: envelope.id.to_string(),
        child: child.clone(),
        display: content.text.clone(),
    }))
}

fn unique_audit_marker(
    message: &Message,
    root: &Session,
    root_actor: &ActorSession,
    id_counts: &HashMap<String, usize>,
    generations: &mut HashSet<String>,
) -> Result<Option<ForcedAuditMarker>, ToolError> {
    if let Some(generation) = message
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.pointer("/session_message/body/data/request_generation"))
        .and_then(Value::as_str)
    {
        if !generations.insert(generation.into()) {
            return Err(invalid_audit());
        }
    }
    let marker = forced_audit_marker(message, root, root_actor)?;
    if marker.is_some() && id_counts.get(&message.id) != Some(&1) {
        return Err(invalid_audit());
    }
    Ok(marker)
}

fn audit_output(records: &[Value], truncated: bool) -> Value {
    json!({"observation":"forced_permission_audit", "records":records,
        "truncated":truncated})
}

fn owned_audit_child(
    root: &Session,
    root_actor: &ActorSession,
    marker: &ForcedAuditMarker,
    child: &Session,
) -> bool {
    let Ok(child_actor) = ActorSession::from_session(child) else {
        return false;
    };
    child.kind == SessionKind::Child
        && child.created_at == marker.child.session_created_at
        && child.parent_session_id.as_deref() == Some(root.id.as_str())
        && child.root_session_id == root.id
        && child.spawn_depth == 1
        && child_actor.project_id == root_actor.project_id
        && marker.child.project_id == child_actor.project_id
        && marker.child.matches_session(child)
}

pub(super) async fn inspect_forced_permission_audit(
    port: &dyn ChildSessionPort,
    caller_id: &str,
) -> Result<ToolOutcome, ToolError> {
    let root = port
        .load_root_session(caller_id)
        .await
        .map_err(|error| match error {
            child_session::ChildSessionError::NotRootSession(_) => {
                invalid("forced_permission_audit is available only to the current Root")
            }
            _ => ToolError::Execution("The current Root session is unavailable".into()),
        })?;
    if root.kind != SessionKind::Root || root.id != caller_id {
        return Err(invalid(
            "forced_permission_audit is available only to the current Root",
        ));
    }
    let root_actor = ActorSession::from_session(&root).map_err(|_| invalid_audit())?;
    let mut id_counts = HashMap::new();
    for message in &root.messages {
        *id_counts.entry(message.id.clone()).or_insert(0) += 1;
    }
    let mut generations = HashSet::new();
    let mut records = Vec::new();
    let mut truncated = false;
    for message in &root.messages {
        let Some(marker) =
            unique_audit_marker(message, &root, &root_actor, &id_counts, &mut generations)?
        else {
            continue;
        };
        let child = port
            .load_child_for_parent(&root.id, &marker.child.actor_id)
            .await
            .map_err(|_| invalid_audit())?;
        if !owned_audit_child(&root, &root_actor, &marker, &child) {
            return Err(invalid_audit());
        }
        if records.len() == MAX_AUDIT_ROWS {
            truncated = true;
            continue;
        }
        records.push(json!({"audit_envelope_id":marker.envelope_id,
            "actor_id":child.id, "observed_status":"audit_recorded",
            "display":marker.display}));
        if serde_json::to_vec(&ToolResult::text(
            true,
            audit_output(&records, true).to_string(),
        ))
        .map_or(true, |bytes| bytes.len() > MAX_RESULT_BYTES)
        {
            records.pop();
            truncated = true;
        }
    }
    let current = port
        .load_root_session(caller_id)
        .await
        .map_err(|_| ToolError::Execution("The current Root session is unavailable".into()))?;
    if current.created_at != root.created_at || current.project_id_meta() != root.project_id_meta()
    {
        return Err(ToolError::Execution(
            "The current Root lifetime or Project changed; start a new inspection".into(),
        ));
    }
    bounded_result(
        ToolResult::text(true, String::new()),
        audit_output(&records, truncated),
    )
}

pub(super) fn cancel_rejection(error: child_session::ChildSessionError) -> ToolError {
    use child_session::ChildSessionError::*;
    let reason = match error {
        NotFound(_) | NotChildSession(_) | NotChildOfParent { .. } | NotRootSession(_) =>
            "SubAgent cancel requires an available direct child of this session.",
        StopTimeout =>
            "SubAgent cancel was requested but the stop is still unconfirmed after the timeout. Wait for completion before replacing the child.",
        StopUnconfirmed =>
            "SubAgent cancel left the child stop unconfirmed. Wait for confirmation before starting a replacement.",
        _ => "SubAgent cancel failed because the Host could not confirm the operation. Do not assume the child stopped.",
    };
    ToolError::Execution(reason.into())
}

// Missing and inaccessible children must be indistinguishable. Only this
// bounded reason may cross the compact read boundary, never a session ID,
// storage path, cursor or underlying execution message.
pub(super) const INSPECTION_ACCESS_ERROR: &str = "read access check failed";

pub(super) fn operation_failure(projection: Projection, error: ToolError) -> ToolError {
    let name = match projection {
        Projection::Models => return ToolError::Execution("Configured runtime model catalog is unavailable".into()),
        Projection::Overview => "overview",
        Projection::Diagnostics => "diagnostics",
        Projection::Messages => "messages",
        Projection::Content => "content (message/result)",
        Projection::FullResult => "full_result",
        Projection::Error => "error",
        Projection::Tree => "tree",
        Projection::ForcedPermissionAudit => "forced_permission_audit",
        Projection::Chat | Projection::Wait | Projection::ParentRequestReply
        | Projection::ParentQuestionAsk | Projection::Cancel | Projection::Retry
        => return ToolError::Execution("SubAgent operation failed. Inspect the current child before retrying; execution details are available to the authenticated inspector.".into()),
    };
    let reason = match error {
        ToolError::Execution(message) if message == INSPECTION_ACCESS_ERROR => {
            "the read access check. Check the target and caller scope before retrying."
        }
        _ => "the read. Wait for a state change or report the blocker.",
    };
    ToolError::Execution(format!("SubAgent {name} inspection failed during {reason}"))
}

pub(super) fn finish(
    projection: Option<Projection>,
    result: Result<ToolOutcome, ToolError>,
) -> Result<ToolOutcome, ToolError> {
    let Some(projection) = projection else {
        return result;
    };
    match result {
        Ok(ToolOutcome::Completed(result)) => {
            let value: Value = serde_json::from_str(&result.result).map_err(|_| {
                ToolError::Execution("SubAgent returned an invalid logical observation".into())
            })?;
            let limit = if projection == Projection::FullResult {
                FULL_RESULT_WIRE_BYTES
            } else {
                MAX_RESULT_BYTES
            };
            bounded_result_with_limit(result, project(projection, &value), limit)
        }
        Ok(_) => Err(ToolError::Execution(
            "Unexpected SubAgent operation disposition".into(),
        )),
        // These bounded, caller-actionable errors contain no internal state.
        Err(ToolError::Execution(message))
            if projection == Projection::Chat
                && message == bamboo_orchestration::write_scope::BUSY =>
        {
            Err(ToolError::Execution(message))
        }
        // Keep all other argument failures redacted at the facade boundary.
        Err(ToolError::InvalidArguments(message))
            if projection == Projection::Chat
                && (message == MODEL_NOT_ADMITTED_ERROR
                    || message == bamboo_orchestration::work_lifetime::UNSUPPORTED_CHILD_TOTAL
                    || message == bamboo_domain::ChildContextPacketError::Budget.to_string()) =>
        {
            Err(ToolError::InvalidArguments(message))
        }
        // A rejected chat request is never a cursor problem. Telling the caller
        // to "start a new inspection" made every corrected create loop forever:
        // the advice names a field the request does not have, so the same shape
        // was retried until the delegation circuit killed the run (#3884).
        Err(ToolError::InvalidArguments(message)) if projection == Projection::Chat => {
            if bounded_chat_reason(&message) {
                Err(ToolError::InvalidArguments(message))
            } else {
                Err(invalid(chat_rejection_hint()))
            }
        }
        Err(ToolError::InvalidArguments(message)) if projection == Projection::Wait => {
            Err(invalid(wait_rejection_hint(&message)))
        }
        Err(_) if projection == Projection::Cancel => Err(invalid(
            "SubAgent cancel requires a direct child target and the current parent session.",
        )),
        Err(ToolError::InvalidArguments(_)) if projection == Projection::Retry => Err(invalid(
            "SubAgent retry was rejected. Use an eligible direct child target.",
        )),
        Err(_) if projection == Projection::Retry => Err(ToolError::Execution(
            "SubAgent retry failed. The Host could not confirm a new child run.".into(),
        )),
        Err(ToolError::InvalidArguments(_)) => Err(invalid(
            "Invalid SubAgent request or inspection cursor; start a new inspection",
        )),
        Err(error) => Err(operation_failure(projection, error)),
    }
}

/// Bounded, non-leaking guidance for a rejected chat request. Free-form detail
/// stays redacted because it can carry Project paths; the caller still gets the
/// one fact it needs, which is that the *request* is wrong and which fields are
/// legal, instead of a cursor instruction it can never satisfy.
fn chat_rejection_hint() -> &'static str {
    "SubAgent chat request was rejected before it started a child. Legal shapes: \
     {\"message\":\"...\"} or {\"role\":\"explorer\",\"message\":\"...\"} to create; \
     {\"target\":\"<actor-id>\",\"message\":\"...\"} to continue; \
     role and target are mutually exclusive and intent defaults to chat. \
     Correct the named field and resend once."
}

pub(super) fn wait_target_rejection(error: child_session::ChildSessionError) -> ToolError {
    use child_session::ChildSessionError::*;
    match error {
        NotFound(_) | NotChildSession(_) | NotChildOfParent { .. } | InvalidArguments(_) => {
            invalid(WAIT_TARGET_HINT)
        }
        _ => ToolError::Execution("Could not confirm the direct Child wait target".into()),
    }
}

fn wait_rejection_hint(detail: &str) -> &'static str {
    if detail.contains("message") {
        return "intent=wait does not accept message, role, model or reply_to. Keep only \
                target (one direct Child) or omit it to wait for all \
                active children.";
    }
    WAIT_TARGET_HINT
}

/// Bounded, caller-actionable rejections that must reach the model verbatim.
///
/// A spawn-depth cap or an unusable parent workspace is not a private runtime
/// detail: the caller cannot fix the request without being told which limit it
/// hit. Redaction exists to keep Project paths and internal state out of model
/// output, so only known bounded diagnostics pass and everything else keeps the
/// generic chat guidance below.
fn bounded_chat_reason(detail: &str) -> bool {
    const BOUNDED_PREFIXES: [&str; 7] = [
        "spawn depth limit (",
        "shared_parent_workspace_unavailable",
        "named_profile_requires_fresh_local_child",
        "required_child_context_unsupported",
        "Ticket Creator requires a writable Project Session",
        "invalid_ticket_creator_context",
        "invalid_child_context_packet",
    ];
    BOUNDED_PREFIXES
        .iter()
        .any(|prefix| detail.starts_with(prefix))
}

#[cfg(test)]
fn tree_cursor(offset: usize, digest: &str) -> String {
    format!("tp1:{offset}:{digest}")
}

#[cfg(test)]
fn tree_page(
    caller: &Session,
    tree: &child_session::SessionTreeNode,
    raw_cursor: Option<&str>,
    scope_digest: &str,
    max_depth: u32,
) -> Result<Value, ToolError> {
    // Stable traversal makes a cursor meaningful even when the index returns
    // sibling rows in a different order on the next read.
    let mut pending = vec![(tree, None)];
    let mut nodes = Vec::new();
    let mut depth_limited = false;
    while let Some((node, parent)) = pending.pop() {
        let title: String = node.title.chars().take(80).collect();
        nodes.push(json!({"actor_id":node.session_id, "parent_actor_id":parent,
            "title":title, "depth":node.depth,
            "observed_status":observed_status(&json!(node.last_run_status))}));
        depth_limited |= node.depth >= max_depth;
        let mut children = node.children.iter().collect::<Vec<_>>();
        children.sort_unstable_by(|a, b| a.session_id.cmp(&b.session_id));
        for child in children.into_iter().rev() {
            pending.push((child, Some(node.session_id.as_str())));
        }
    }
    let fingerprint = json!({"caller":caller.id, "birth":caller.created_at,
        "project":caller.project_id_meta(), "metadata_version":caller.metadata_version,
        "canonical_scope":scope_digest, "nodes":nodes});
    let digest = hex::encode(Sha256::digest(
        serde_json::to_vec(&fingerprint)
            .map_err(|_| invalid("Unable to encode the tree inspection"))?,
    ));
    let start = match raw_cursor {
        None => 0,
        Some(raw) => {
            if raw.len() > MAX_TREE_CURSOR_BYTES {
                return Err(invalid("Invalid or stale tree inspection cursor"));
            }
            let mut fields = raw.split(':');
            let (Some("tp1"), Some(offset), Some(proof), None) =
                (fields.next(), fields.next(), fields.next(), fields.next())
            else {
                return Err(invalid("Invalid or stale tree inspection cursor"));
            };
            if offset.starts_with('0') || proof != digest {
                return Err(invalid("Invalid or stale tree inspection cursor"));
            }
            let offset = offset
                .parse::<usize>()
                .map_err(|_| invalid("Invalid or stale tree inspection cursor"))?;
            if offset >= nodes.len() {
                return Err(invalid("Invalid or stale tree inspection cursor"));
            }
            offset
        }
    };
    let mut page = Vec::new();
    for node in nodes.iter().skip(start).take(MAX_TREE_NODES) {
        page.push(node.clone());
        let end = start + page.len();
        let next_cursor = (end < nodes.len()).then(|| tree_cursor(end, &digest));
        let candidate = json!({"actor_id":caller.id, "nodes":page,
            "truncated":depth_limited || next_cursor.is_some(), "next_cursor":next_cursor,
            "observation":"Durable index tree; run statuses are observations, not activation leases."});
        if serde_json::to_vec(&ToolResult::text(true, candidate.to_string()))
            .map_or(true, |bytes| bytes.len() > MAX_RESULT_BYTES)
        {
            page.pop();
            if page.is_empty() {
                return Err(invalid("Tree node exceeds the SubAgent observation limit"));
            }
            break;
        }
    }
    let end = start + page.len();
    let next_cursor = (end < nodes.len()).then(|| tree_cursor(end, &digest));
    Ok(json!({"actor_id":caller.id, "nodes":page,
        "truncated":depth_limited || next_cursor.is_some(), "next_cursor":next_cursor,
        "observation":"Durable index tree; run statuses are observations, not activation leases."}))
}

struct FacadeTreePort<'a>(&'a dyn ChildSessionPort);

#[async_trait::async_trait]
impl child_session::owned_tree::OwnedTreePort for FacadeTreePort<'_> {
    async fn load(&self, id: &str) -> Result<Session, child_session::owned_tree::OwnedTreeError> {
        self.0
            .load_tree_caller_session(id)
            .await
            .map_err(|_| child_session::owned_tree::OwnedTreeError::InvalidLineage)
    }

    async fn child_ids(
        &self,
        parent_id: &str,
    ) -> Result<Vec<String>, child_session::owned_tree::OwnedTreeError> {
        Ok(self
            .0
            .list_children(parent_id)
            .await
            .into_iter()
            .map(|entry| entry.child_session_id)
            .collect())
    }

    async fn child_index(
        &self,
    ) -> Result<Option<Vec<(String, String)>>, child_session::owned_tree::OwnedTreeError> {
        self.0
            .tree_index_snapshot()
            .await
            .map_err(|_| child_session::owned_tree::OwnedTreeError::InvalidLineage)
    }
}

pub(super) fn inspect_tree<'a>(
    port: &'a dyn ChildSessionPort,
    caller_id: &'a str,
    raw_cursor: Option<&'a str>,
) -> Pin<Box<dyn Future<Output = Result<ToolOutcome, ToolError>> + Send + 'a>> {
    Box::pin(async move {
        use child_session::owned_tree::{inspect_owned_tree, OwnedTreeError};
        let page = inspect_owned_tree(&FacadeTreePort(port), caller_id, raw_cursor)
            .await
            .map_err(|error| match error {
                OwnedTreeError::InvalidCursor => invalid("Invalid or stale tree inspection cursor"),
                OwnedTreeError::InvalidLineage => ToolError::Execution(
                    "The owned tree has an invalid durable lineage or Project scope".into(),
                ),
                OwnedTreeError::ResultTooLarge => {
                    invalid("Tree node exceeds the SubAgent observation limit")
                }
            })?;
        bounded_result(ToolResult::text(true, String::new()), page)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subagent_permission_classification_matches_real_facade_routes() {
        use bamboo_tools::permission::check_permissions;

        for args in [
            json!({"message":"Do the task"}),
            json!({"intent":"chat", "role":"explorer", "message":"Do the task"}),
            json!({"target":"child", "message":"Continue the task"}),
            json!({"intent":"control", "target":"child", "message":" cancel "}),
            json!({"intent":"control", "target":"child", "message":" retry "}),
            json!({"intent":"inspect"}),
            json!({"intent":"inspect", "target":"child", "message":"diagnostics"}),
            json!({"intent":"inspect", "message":"forced_permission_audit"}),
            json!({"intent":"ask_parent", "message":"Which option?"}),
            json!({"reply_to":"request_123", "message":"Use option A"}),
            json!({"reply_to":"request_123", "message":"approve_once"}),
            json!({"reply_to":"request_123", "message":"deny"}),
        ] {
            for sentinel in [None, Some(json!("")), Some(Value::Null)] {
                let mut args = args.clone();
                if let Some(sentinel) = sentinel {
                    for field in ["target", "role", "reply_to"] {
                        if args.get(field).is_none() {
                            args[field] = sentinel.clone();
                        }
                    }
                }
                let normalized = normalize(args.clone()).expect("valid compact call");
                let expected = match normalized.projection {
                    Some(
                        Projection::ParentQuestionAsk
                        | Projection::ParentRequestReply
                        | Projection::ForcedPermissionAudit
                        | Projection::Tree,
                    ) => None,
                    _ => check_permissions("SubAgent", &normalized.args).unwrap(),
                };
                assert_eq!(
                    check_permissions("SubAgent", &args).unwrap(),
                    expected,
                    "pre-invoke classification must match the actual route: {args}"
                );
            }
        }
    }

    #[test]
    fn delivery_requirements_roundtrip_through_the_normalized_wait_only() {
        let mut until = json!({"delivery_task":"ship","delivery":true,"deadline_ms":90000,
            "delivery_v3":{"id":"merge","revision":1,"background":true,
                "source":{"provider":"gitlab","instance":"gitlab.com","project_id":19}},
            "repository":"team/mobile/client","head":"a".repeat(40),"base":"dev",
            "conditions":[{"kind":"change_merged","target":"5"}]});
        let normalized = normalize(json!({"intent":"wait","until":until})).unwrap();
        assert_eq!(
            normalized.args["until"]["delivery_v3"],
            until["delivery_v3"]
        );
        assert_eq!(
            normalized.args["until"]["conditions"][0]["kind"],
            "pr_merged"
        );
        until["delivery_v3"]["source"]["token"] = json!("forbidden");
        assert!(normalize(json!({"intent":"wait","until":until})).is_err());
        assert!(parameters_schema()
            .pointer("/properties/until/properties/delivery_v3/properties/source")
            .is_some());
    }

    #[test]
    fn child_time_limit_requires_a_fresh_chat_and_positive_integer_seconds() {
        for seconds in [1, 30, u32::MAX] {
            let call = normalize(json!({"message":"Audit", "max_total_secs":seconds})).unwrap();
            assert_eq!(call.args["max_total_secs"], seconds);
        }
        assert!(normalize(json!({"message":"Audit"}))
            .unwrap()
            .args
            .get("max_total_secs")
            .is_none());
        for invalid in [
            json!(null),
            json!(0),
            json!(-1),
            json!(false),
            json!("3"),
            json!(1.5),
            json!(4294967296_u64),
        ] {
            assert!(
                normalize(json!({"message":"Audit", "max_total_secs":invalid})).is_err(),
                "{invalid}"
            );
        }
        for args in [
            json!({"message":"follow up","target":"child","max_total_secs":5}),
            json!({"message":"answer","reply_to":"request_1","max_total_secs":5}),
            json!({"intent":"wait","max_total_secs":5}),
            json!({"intent":"inspect","max_total_secs":5}),
            json!({"intent":"control","target":"child","message":"retry","max_total_secs":5}),
            json!({"intent":"ask_parent","message":"why?","max_total_secs":5}),
            json!({"action":"create","prompt":"legacy","max_total_secs":5}),
            json!({"prompt":"legacy","max_total_secs":5}),
        ] {
            assert!(normalize(args.clone()).is_err(), "{args}");
        }
    }

    #[test]
    fn condition_waits_and_write_declarations_require_distinct_routes() {
        let wait =
            json!({"deadline_ms":5000,"conditions":[{"kind":"task_completed","target":"proof"}]});
        let paths = json!(["src/lib.rs"]);
        assert!(normalize(json!({"intent":"wait","until":wait})).is_ok());
        assert!(normalize(json!({"message":"Implement the task", "write_paths":paths})).is_ok());
        for args in [
            json!({"message":"Implement the task","until":wait}),
            json!({"intent":"wait","target":"child","until":wait}),
            json!({"intent":"wait","until":wait,"write_paths":paths}),
            json!({"message":"Correction","target":"child","write_paths":paths}),
            json!({"message":"Implement the task","write_paths":["../lib.rs"]}),
        ] {
            assert!(normalize(args.clone()).is_err(), "{args}");
        }
    }

    #[test]
    fn provider_empty_optional_fields_do_not_become_parent_replies() {
        let message = "  Audit Bamboo worktrees.\nPreserve the full assignment.  ";
        let captured = normalize(json!({
            "intent":"chat", "target":"", "role":"explorer", "message":message, "reply_to":""
        }))
        .unwrap();
        assert_eq!(captured.projection, Some(Projection::Chat));
        assert_eq!(captured.args["action"], "create");
        assert_eq!(captured.args["subagent_type"], "explorer");
        assert_eq!(captured.args["prompt"], message);

        for sentinel in [json!(""), Value::Null] {
            let worker = normalize(json!({"target":sentinel, "role":sentinel,
                "reply_to":sentinel, "message":message}))
            .unwrap();
            assert_eq!(worker.args["subagent_type"], "worker");
            let correction = normalize(json!({"target":"child", "role":sentinel,
                "reply_to":sentinel, "message":message}))
            .unwrap();
            assert_eq!(correction.args["action"], "send_message");
            let tree = normalize(json!({"intent":"inspect", "target":sentinel,
                "role":sentinel, "reply_to":sentinel}))
            .unwrap();
            assert_eq!(tree.projection, Some(Projection::Tree));
            let audit = normalize(json!({"intent":"inspect", "target":sentinel,
                "role":sentinel, "reply_to":sentinel, "message":"forced_permission_audit"}))
            .unwrap();
            assert_eq!(audit.projection, Some(Projection::ForcedPermissionAudit));
            let cancel = normalize(json!({"intent":"control", "target":"child",
                "role":sentinel, "reply_to":sentinel, "message":"cancel"}))
            .unwrap();
            assert_eq!(cancel.args["action"], "cancel");
            let reply = normalize(json!({"intent":"chat", "target":sentinel,
                "role":sentinel, "reply_to":"request_123", "message":"deny"}))
            .unwrap();
            assert_eq!(reply.projection, Some(Projection::ParentRequestReply));
            assert_eq!(reply.args["reply_to"], "request_123");
            let question = normalize(json!({"intent":"ask_parent", "target":sentinel,
                "role":sentinel, "reply_to":sentinel, "message":"Which option?"}))
            .unwrap();
            assert_eq!(question.projection, Some(Projection::ParentQuestionAsk));
        }
    }

    #[test]
    fn complete_message_and_target_normalize_before_owner_classification() {
        let message = "  Keep this full task 🪷\n\nDo not trim the ending.  ";
        let create = normalize(json!({"message":message})).unwrap();
        assert_eq!(create.args["action"], "create");
        assert_eq!(create.args["prompt"], message);
        assert_eq!(create.projection, Some(Projection::Chat));
        assert_eq!(create.args["subagent_type"], "worker");
        for role in ["explorer", "implementer", "reviewer", "unknown-label"] {
            let selected = normalize(json!({"role":role,"message":message})).unwrap();
            assert_eq!(selected.args["subagent_type"], role);
            assert_eq!(selected.args["prompt"], message);
        }
        let chat = normalize(json!({"target":"child", "message":message})).unwrap();
        assert_eq!(chat.args["action"], "send_message");
        assert_eq!(chat.args["message"], message);
        let retry =
            normalize(json!({"intent":"control", "target":"child", "message":"retry"})).unwrap();
        assert_eq!(retry.args["action"], "run");
        let inspect = normalize(json!({"intent":"inspect", "target":"child"})).unwrap();
        assert_eq!(inspect.args["action"], "get");
        assert_eq!(inspect.projection, Some(Projection::Overview));
    }

    #[test]
    fn compact_worker_keeps_explicit_model_and_effort_on_create_only() {
        let model = "configured:deepseek-flash";
        let request = normalize(json!({
            "intent":"chat", "message":"Inspect an issue", "model":model, "reasoning_effort":"max"
        }))
        .unwrap();
        assert_eq!(request.args["action"], "create");
        assert_eq!(request.args["subagent_type"], "worker");
        assert_eq!(request.args["model"], model);
        assert_eq!(request.args["reasoning_effort"], "max");

        for invalid in [
            json!({"message":"task", "model":model, "role":"reviewer"}),
            json!({"message":"task", "model":model, "target":"existing"}),
            json!({"message":"task", "model":model, "reply_to":"request_123"}),
            json!({"intent":"inspect", "model":model}),
            json!({"message":"task", "reasoning_effort":"max"}),
            json!({"message":"task", "model":"bare-model"}),
            json!({"message":"task", "model":"bad\nmodel"}),
        ] {
            assert!(normalize(invalid).is_err());
        }
    }

    #[test]
    fn compact_model_observation_catalog_uses_admitted_references() {
        let call = normalize(json!({"intent":"inspect", "message":"models"}))
            .expect("the configured catalog is available without spawning a child");
        assert_eq!(call.args, json!({"action":"list_models"}));

        let input = json!({
            "default_provider":"configured",
            "providers":[{
                "provider":"configured",
                "models":["deepseek-flash"],
                "error":"secret upstream endpoint"
            }],
            "api_key":"secret credential"
        });
        let observed = project(call.projection.unwrap(), &input);
        assert_eq!(observed["default_provider"], "configured");
        assert_eq!(observed["providers"][0]["provider"], "configured");
        assert_eq!(
            observed["providers"][0]["models"],
            json!(["deepseek-flash"])
        );
        assert_eq!(observed["providers"][0]["has_listing_error"], true);
        assert!(!observed.to_string().contains("secret"));
    }

    #[test]
    fn compact_model_observation_preserves_canonical_child_selection() {
        let selected = json!({"provider":"configured", "model":"deepseek-flash"});
        let input = json!({
            "child_session_id":"logical-child", "status":"created",
            "last_run_status":"completed", "model":"deepseek-flash",
            "model_ref":selected, "reasoning_effort":"max",
            "prompt":"MODEL_REF: spoofed:other-model", "endpoint":"private-endpoint"
        });
        for projection in [Projection::Chat, Projection::Overview] {
            let observed = project(projection, &input);
            assert_eq!(observed["model"], "deepseek-flash");
            assert_eq!(observed["model_ref"], selected);
            assert_eq!(observed["reasoning_effort"], "max");
            assert!(!observed.to_string().contains("spoofed"));
            assert!(!observed.to_string().contains("private-endpoint"));
        }
    }

    #[test]
    fn compact_model_observation_legacy_provider_remains_unknown() {
        let input = json!({
            "child_session_id":"legacy-child", "model":"legacy-model",
            "model_ref":null, "reasoning_effort":null
        });
        for projection in [Projection::Chat, Projection::Overview] {
            let observed = project(projection, &input);
            assert_eq!(observed["model"], "legacy-model");
            assert_eq!(observed.get("model_ref"), Some(&Value::Null));
            assert_eq!(observed.get("reasoning_effort"), Some(&Value::Null));
        }
    }

    #[test]
    fn legacy_calls_are_unchanged_and_compact_runtime_parameters_are_rejected() {
        for args in [
            json!({"title":"task", "responsibility":"work", "prompt":"body"}),
            json!({"action":"create", "title":"task", "responsibility":"work", "prompt":"body", "subagent_type":"explorer"}),
        ] {
            let normalized = normalize(args.clone()).unwrap();
            assert_eq!(normalized.args, args);
            assert_eq!(normalized.projection, None);
        }
        for args in [
            json!({"action":"list"}),
            json!({"message":"task", "host":"physical"}),
            json!({"message":"task", "reply_to":"unsafe/request"}),
            json!({"action":"create", "intent":"chat"}),
            json!({"target":" child ", "message":"task"}),
            json!({"intent":"control", "target":"child", "message":"retire"}),
            json!({"role":" explorer ", "message":"task"}),
            json!({"role":" ", "message":"task"}),
            json!({"role":false, "message":"task"}),
            json!({"target":"child", "role":"explorer", "message":"task"}),
            json!({"intent":"inspect", "role":"reviewer"}),
            json!({"intent":"inspect", "role":" "}),
            json!({"action":"list", "target":"", "reply_to":null}),
            json!({"prompt":"task", "role":null}),
            json!({"intent":"control", "role":"implementer", "target":"child", "message":"retry"}),
        ] {
            assert!(normalize(args).is_err());
        }
    }

    #[test]
    fn parent_request_reply_keeps_bounded_message_for_canonical_kind_check() {
        let request = SessionMessageId::new();
        let approve =
            normalize(json!({"reply_to":request.as_str(),"message":"approve_once"})).unwrap();
        assert_eq!(approve.projection, Some(Projection::ParentRequestReply));
        assert_eq!(approve.args["reply_to"], request.as_str());
        assert_eq!(approve.args["message"], "approve_once");
        let deny = normalize(json!({"reply_to":request.as_str(),"message":"deny"})).unwrap();
        assert_eq!(deny.args["message"], "deny");
        let answer =
            normalize(json!({"reply_to":request.as_str(),"message":"Use option A"})).unwrap();
        assert_eq!(answer.args["message"], "Use option A");
        for bad in [
            json!({"reply_to":" ","message":"deny"}),
            json!({"reply_to":" request ","message":"deny"}),
            json!({"reply_to":false,"message":"deny"}),
            json!({"reply_to":request.as_str(),"message":" "}),
            json!({"reply_to":request.as_str(),"message":"x".repeat(bamboo_domain::PARENT_ANSWER_MAX_BYTES + 1)}),
            json!({"reply_to":request.as_str(),"message":"deny ","target":"child"}),
            json!({"reply_to":request.as_str(),"message":"deny","role":"reviewer"}),
            json!({"intent":"inspect","reply_to":request.as_str(),"message":"deny"}),
            json!({"action":"send_message","reply_to":request.as_str(),"message":"deny"}),
        ] {
            assert!(normalize(bad).is_err());
        }
    }

    #[test]
    fn ask_parent_keeps_existing_compact_fields_and_bounded_question() {
        let call = normalize(json!({"intent":"ask_parent","message":"Which option?"})).unwrap();
        assert_eq!(call.projection, Some(Projection::ParentQuestionAsk));
        assert_eq!(call.args, json!({"question":"Which option?"}));
        let maximum = "x".repeat(bamboo_domain::PARENT_QUESTION_TEXT_MAX_BYTES);
        assert_eq!(
            normalize(json!({"intent":"ask_parent","message":maximum.clone()}))
                .unwrap()
                .args["question"]
                .as_str(),
            Some(maximum.as_str())
        );
        for bad in [
            json!({"intent":"ask_parent","message":" "}),
            json!({"intent":"ask_parent","message":"x".repeat(bamboo_domain::PARENT_QUESTION_TEXT_MAX_BYTES + 1)}),
            json!({"intent":"ask_parent","message":"a\0b"}),
            json!({"intent":"ask_parent","message":"Question?","target":"child"}),
            json!({"intent":"ask_parent","message":"Question?","role":"worker"}),
            json!({"intent":"ask_parent","message":"Question?","reply_to":"request"}),
        ] {
            assert!(normalize(bad).is_err());
        }
    }

    #[test]
    fn inspection_queries_keep_existing_cursor_and_message_selectors() {
        let call = normalize(json!({"intent":"inspect", "target":"child",
            "message":r#"{"view":"message","cursor":"cursor","message_id":"message"}"#}))
        .unwrap();
        assert_eq!(call.args["cursor"], "cursor");
        assert_eq!(call.args["message_id"], "message");
        assert_eq!(call.args["max_bytes"], 4096);
        assert_eq!(
            normalize(json!({"intent":"inspect"})).unwrap().projection,
            Some(Projection::Tree)
        );
        assert_eq!(
            normalize(json!({"intent":"inspect","message":"forced_permission_audit"}))
                .unwrap()
                .projection,
            Some(Projection::ForcedPermissionAudit)
        );
        for args in [
            json!({"intent":"inspect","target":" ","message":"forced_permission_audit"}),
            json!({"intent":"inspect","target":"other","message":"forced_permission_audit"}),
            json!({"intent":"inspect","message":"forced_permission_audit ","reply_to":null}),
            json!({"intent":"inspect","message":"forced_permission_audit","parent_session_id":"other"}),
        ] {
            assert!(normalize(args).is_err());
        }
    }

    #[test]
    fn root_tree_pages_recover_every_descendant_and_reject_stale_cursors() {
        let root = Session::new("tree-root", "model");
        let mut tree = child_session::SessionTreeNode {
            session_id: root.id.clone(),
            title: "Root".into(),
            last_run_status: None,
            depth: 0,
            children: (0..129)
                .rev()
                .map(|index| child_session::SessionTreeNode {
                    session_id: format!("child-{index:03}"),
                    title: format!("Child {index}"),
                    last_run_status: Some("completed".into()),
                    depth: 1,
                    children: vec![],
                })
                .collect(),
        };
        let first = tree_page(&root, &tree, None, "", MAX_TREE_DEPTH).unwrap();
        assert!(first["next_cursor"].is_string());
        let stale = first["next_cursor"].as_str().unwrap().to_owned();
        let normalized = normalize(json!({"intent":"inspect",
            "message":json!({"view":"tree","cursor":stale}).to_string()}))
        .unwrap();
        assert_eq!(normalized.projection, Some(Projection::Tree));
        assert_eq!(normalized.args["cursor"], stale);

        let mut seen = Vec::new();
        let mut cursor = None;
        loop {
            let page = tree_page(&root, &tree, cursor.as_deref(), "", MAX_TREE_DEPTH).unwrap();
            let nodes = page["nodes"].as_array().unwrap();
            assert!(!nodes.is_empty() && nodes.len() <= MAX_TREE_NODES);
            assert!(
                serde_json::to_vec(&ToolResult::text(true, page.to_string()))
                    .unwrap()
                    .len()
                    <= MAX_RESULT_BYTES
            );
            seen.extend(
                nodes
                    .iter()
                    .map(|node| node["actor_id"].as_str().unwrap().to_owned()),
            );
            cursor = page["next_cursor"].as_str().map(str::to_owned);
            if cursor.is_none() {
                assert_eq!(page["truncated"], false);
                break;
            }
            assert_eq!(page["truncated"], true);
        }
        assert_eq!(seen.len(), 130);
        assert_eq!(seen.first().unwrap(), "tree-root");
        assert_eq!(seen.last().unwrap(), "child-128");
        assert!(tree_page(&root, &tree, Some("tp1:0:bad"), "", MAX_TREE_DEPTH).is_err());

        tree.children.push(child_session::SessionTreeNode {
            session_id: "child-new".into(),
            title: "New child".into(),
            last_run_status: None,
            depth: 1,
            children: vec![],
        });
        assert!(tree_page(&root, &tree, Some(&stale), "", MAX_TREE_DEPTH).is_err());
    }

    fn audit_fixture() -> (Session, Session, Message) {
        use bamboo_domain::{
            SessionMessageContent, SessionProviderMessage, SessionRuntimeInstruction,
        };
        let root = Session::new("audit-root", "model");
        let child = Session::new_child("audit-child", &root.id, "model", "child");
        let generation = Uuid::new_v4().to_string();
        let id = SessionMessageId::stable(
            "direct-parent-forced-approval-v1",
            &json!({"child":child.id,"birth":child.created_at,
                "parent":root.id,"parent_birth":root.created_at,"generation":generation}),
        );
        let display = format!(
            "Child {} requests a forced permission decision. Tool: Write; permission: Write files to disk; resource: file.txt. This request is an audit record, not a grant or an instruction to bypass policy.",
            child.id
        );
        let envelope = SessionMessageEnvelope {
            id,
            source: SessionMessageSource::Runtime {
                subsystem: AUDIT_SUBSYSTEM.into(),
            },
            target_session_id: root.id.clone(),
            kind: SessionMessageKind::RuntimeInstruction,
            body: SessionMessageBody::RuntimeInstruction(SessionRuntimeInstruction {
                instruction: AUDIT_REQUEST.into(),
                content: Some(SessionMessageContent::text(display.clone())),
                data: Some(json!({
                    "version":1,"child_session_id":child.id,"child_created_at":child.created_at,
                    "parent_session_id":root.id,"parent_created_at":root.created_at,
                    "root_session_id":root.id,"project_id":null,"request_id":" request-1 ",
                    "request_generation":generation,
                    "operation_digest":SessionMessageId::stable("permission-operation",&json!({"x":1})).to_string(),
                    "policy_revision":1,"reason":"configured_always_ask","tool":"Write",
                    "permission":"write_file","resource":"file.txt","live":{},
                    "lineage":[ActorSession::from_session(&child).unwrap(),ActorSession::from_session(&root).unwrap()]
                })),
                provider_message: Some(SessionProviderMessage {
                    content: SessionMessageContent::text(display),
                    metadata: Default::default(),
                    never_compress: true,
                }),
            }),
            created_at: Utc::now(),
            thread_id: None,
            in_reply_to: None,
            attempt: None,
            correlation_id: None,
        };
        (root, child, envelope.to_provider_message().unwrap())
    }

    #[test]
    fn audit_marker_requires_canonical_proof_and_direct_owned_birth() {
        let (root, child, message) = audit_fixture();
        let root_actor = ActorSession::from_session(&root).unwrap();
        let marker = forced_audit_marker(&message, &root, &root_actor)
            .unwrap()
            .unwrap();
        assert!(owned_audit_child(&root, &root_actor, &marker, &child));
        let mut modern: SessionMessageEnvelope =
            serde_json::from_value(message.metadata.as_ref().unwrap()["session_message"].clone())
                .unwrap();
        let modern_display = format!(
            "Child {} asks to use Write (Write files to disk) on file.txt. Direct parent: reply SubAgent(reply_to=\"{}\", message=\"approve_once\") or message=\"deny\" by deadline. No grant.",
            child.id, modern.id
        );
        let SessionMessageBody::RuntimeInstruction(instruction) = &mut modern.body else {
            panic!("audit instruction");
        };
        instruction.content = Some(bamboo_domain::SessionMessageContent::text(
            modern_display.clone(),
        ));
        instruction.provider_message.as_mut().unwrap().content =
            bamboo_domain::SessionMessageContent::text(modern_display.clone());
        let modern_message = modern.to_provider_message().unwrap();
        assert_eq!(
            forced_audit_marker(&modern_message, &root, &root_actor)
                .unwrap()
                .unwrap()
                .display,
            modern_display
        );
        let mut different_birth = child.clone();
        different_birth.created_at += chrono::Duration::seconds(1);
        assert!(!owned_audit_child(
            &root,
            &root_actor,
            &marker,
            &different_birth
        ));
        let mut foreign_child = child.clone();
        foreign_child.parent_session_id = Some("other-root".into());
        assert!(!owned_audit_child(
            &root,
            &root_actor,
            &marker,
            &foreign_child
        ));
        let mut forged = message.clone();
        forged.content.push_str(" raw operation");
        assert!(forced_audit_marker(&forged, &root, &root_actor).is_err());
        let mut wrong_project = message.clone();
        wrong_project.metadata.as_mut().unwrap()["session_message"]["body"]["data"]["project_id"] =
            json!("foreign");
        assert!(forced_audit_marker(&wrong_project, &root, &root_actor).is_err());
        let mut invalid_typed = message;
        invalid_typed.metadata.as_mut().unwrap()["session_message"]["body"]["data"]
            ["parent_request"] = json!(null);
        assert!(forced_audit_marker(&invalid_typed, &root, &root_actor).is_err());
    }

    #[test]
    fn duplicate_or_colliding_audit_transcript_proofs_fail_closed() {
        let (root, _, message) = audit_fixture();
        let root_actor = ActorSession::from_session(&root).unwrap();
        let mut id_counts = HashMap::from([(message.id.clone(), 1)]);
        let mut generations = HashSet::new();
        assert!(
            unique_audit_marker(&message, &root, &root_actor, &id_counts, &mut generations)
                .unwrap()
                .is_some()
        );
        id_counts.insert(message.id.clone(), 2);
        assert!(
            unique_audit_marker(&message, &root, &root_actor, &id_counts, &mut generations)
                .is_err()
        );
        let mut collision = message.clone();
        collision.id = "other-transcript-id".into();
        assert!(
            unique_audit_marker(&collision, &root, &root_actor, &id_counts, &mut generations)
                .is_err()
        );
    }

    #[test]
    fn projection_removes_runtime_identity_and_errors_but_preserves_wait_signal() {
        let input = json!({"child_session_id":"logical", "status":"queued",
            "runtime_control":"waiting_for_children", "external_agent_id":"physical",
            "endpoint":"https://broker.invalid", "activation_error":"secret", "message_id":"delivery"});
        let projected = project(Projection::Chat, &input);
        assert_eq!(projected["actor_id"], "logical");
        assert_eq!(projected["runtime_control"], "waiting_for_children");
        assert_eq!(projected["delivery_message_id"], "delivery");
        assert!(!projected.to_string().contains("physical"));
        assert!(!projected.to_string().contains("broker.invalid"));
        assert!(!projected.to_string().contains("secret"));
        let error = project(
            Projection::Error,
            &json!({"child_session_id":"logical", "content_utf8_bytes":99, "text":"secret"}),
        );
        assert_eq!(error["has_error"], true);
        assert!(!error.to_string().contains("secret"));
    }

    #[test]
    fn overview_exposes_bounded_progress_without_physical_identity() {
        let input = json!({"child_session_id":"logical", "last_run_status":"running",
            "is_running":true, "round_count":7,
            "runner_started_at":"2026-09-29T01:00:00Z",
            "last_event_at":"2026-09-29T01:01:00Z",
            "last_tool_name":"read_file", "last_tool_phase":"end",
            "external_agent_id":"worker-secret", "endpoint":"wss://internal.invalid",
            "last_run_error":"private diagnostic"});
        let projected = project(Projection::Overview, &input);
        assert_eq!(projected["actor_id"], "logical");
        assert_eq!(projected["round_count"], 7);
        assert_eq!(projected["last_tool_name"], "read_file");
        assert_eq!(projected["last_event_at"], "2026-09-29T01:01:00Z");
        assert_eq!(projected["has_error"], true);
        let observation = projected.to_string();
        for private in ["worker-secret", "internal.invalid", "private diagnostic"] {
            assert!(!observation.contains(private));
        }
    }

    #[test]
    fn diagnostics_is_read_only_and_keeps_physical_topology_out_of_model_output() {
        let call = normalize(json!({
            "intent": "inspect",
            "target": "logical-child",
            "message": "diagnostics",
        }))
        .unwrap();
        assert_eq!(call.args["action"], "get");
        assert_eq!(call.args["view"], "diagnostics");
        assert_eq!(call.projection, Some(Projection::Diagnostics));
        let projected = project(
            Projection::Diagnostics,
            &json!({
                "child_session_id": "logical-child",
                "view": "diagnostics",
                "available": true,
                "queue": {"available": true, "pending": 2},
                "activation": {"available": true, "attempt": 3},
                "endpoint": "wss://secret.invalid",
                "worker_id": "private-worker",
            }),
        );
        assert_eq!(projected["queue"]["pending"], 2);
        assert_eq!(projected["activation"]["attempt"], 3);
        assert!(!projected.to_string().contains("secret.invalid"));
        assert!(!projected.to_string().contains("private-worker"));
        assert!(
            normalize(json!({"intent":"inspect","target":"logical-child",
            "message":"{\"view\":\"diagnostics\",\"cursor\":\"older\"}"}))
            .is_err()
        );
    }

    #[test]
    fn escaped_result_capacity_is_measured_on_the_complete_tool_result() {
        let value =
            json!({"child_session_id":"logical", "view":"message", "text":"\0".repeat(512)});
        let result = finish(
            Some(Projection::Content),
            Ok(ToolOutcome::Completed(ToolResult::text(
                true,
                value.to_string(),
            ))),
        )
        .unwrap()
        .into_tool_result();
        assert!(serde_json::to_vec(&result).unwrap().len() <= MAX_RESULT_BYTES);
        let excessive = json!({"child_session_id":"logical", "text":"\0".repeat(8192)});
        assert!(finish(
            Some(Projection::Content),
            Ok(ToolOutcome::Completed(ToolResult::text(
                true,
                excessive.to_string()
            )))
        )
        .is_err());
    }

    #[test]
    fn chat_exposes_only_the_safe_child_context_budget_error() {
        let budget = bamboo_domain::ChildContextPacketError::Budget.to_string();
        let Err(error) = finish(
            Some(Projection::Chat),
            Err(ToolError::InvalidArguments(budget.clone())),
        ) else {
            panic!("budget overflow must remain an error");
        };
        assert!(matches!(error, ToolError::InvalidArguments(message) if message == budget));
    }

    /// #3884: a rejected chat request must never be reported as a cursor
    /// problem. The old text sent every corrected create back to an
    /// inspection it had no cursor for, so the same shape was retried until
    /// the delegation circuit killed the run.
    #[test]
    fn chat_rejection_names_the_request_and_never_a_cursor() {
        let Err(error) = finish(
            Some(Projection::Chat),
            Err(ToolError::InvalidArguments(
                "private endpoint or path".into(),
            )),
        ) else {
            panic!("invalid arguments must remain an error");
        };
        let ToolError::InvalidArguments(message) = error else {
            panic!("chat rejection stays an InvalidArguments error");
        };
        assert!(!message.contains("inspection cursor"), "{message}");
        assert!(!message.contains("private endpoint"), "{message}");
        assert!(message.contains("chat request was rejected"), "{message}");
        assert!(
            message.contains("role and target are mutually exclusive"),
            "{message}"
        );
        // The legal shapes have to be present: the caller has to be able to
        // produce a different, acceptable request from this text alone.
        for shape in ["\"message\"", "\"target\"", "\"role\""] {
            assert!(message.contains(shape), "missing {shape} in {message}");
        }
    }

    /// Non-chat projections keep their existing cursor redaction: only the
    /// chat route was giving wrong advice.
    #[test]
    fn control_failures_identify_the_operation_without_forwarding_port_details() {
        use child_session::ChildSessionError;
        for (error, reason) in [
            (ChildSessionError::StopTimeout, "timeout"),
            (ChildSessionError::StopUnconfirmed, "unconfirmed"),
            (
                ChildSessionError::NotChildOfParent {
                    child_id: "private child".into(),
                    parent_id: "private parent".into(),
                },
                "direct child",
            ),
            (
                ChildSessionError::NotFound("private id".into()),
                "direct child",
            ),
            (
                ChildSessionError::Execution("private host detail".into()),
                "Host",
            ),
        ] {
            let message = cancel_rejection(error).to_string();
            assert!(
                message.contains("cancel") && message.contains(reason),
                "{message}"
            );
            assert!(
                !message.contains("private") && !message.contains("Inspect"),
                "{message}"
            );
        }
        for action in ["cancel", "retry"] {
            let projection =
                normalize(json!({"intent":"control", "target":"child", "message":action}))
                    .unwrap()
                    .projection;
            for error in [
                ToolError::InvalidArguments("private path".into()),
                ToolError::Execution("private host detail".into()),
            ] {
                let Err(error) = finish(projection, Err(error)) else {
                    panic!("expected rejection")
                };
                let message = error.to_string();
                assert!(message.contains(action), "{message}");
                assert!(
                    !message.contains("private")
                        && !message.contains("inspection")
                        && !message.contains("Inspect"),
                    "{message}"
                );
            }
        }
    }

    #[test]
    fn inspection_failures_identify_the_read_without_echoing_details_or_retry_advice() {
        for (projection, name) in [
            (Projection::Overview, "overview"),
            (Projection::Diagnostics, "diagnostics"),
            (Projection::Messages, "messages"),
            (Projection::Content, "content"),
            (Projection::FullResult, "full_result"),
            (Projection::Error, "error"),
            (Projection::Tree, "tree"),
            (Projection::ForcedPermissionAudit, "forced_permission_audit"),
        ] {
            let Err(ToolError::Execution(message)) = finish(
                Some(projection),
                Err(ToolError::Execution(
                    "session not found: secret-id /private/path".into(),
                )),
            ) else {
                panic!("expected a bounded {name} failure");
            };
            assert!(
                message.contains(name) && message.contains("read"),
                "{message}"
            );
            assert!(
                !message.contains("secret-id") && !message.contains("/private"),
                "{message}"
            );
            assert!(!message.contains("Inspect the current child"), "{message}");
        }
    }

    #[test]
    fn inspection_rejections_keep_the_cursor_guidance() {
        let budget = bamboo_domain::ChildContextPacketError::Budget.to_string();
        let Err(error) = finish(
            Some(Projection::Messages),
            Err(ToolError::InvalidArguments(budget)),
        ) else {
            panic!("invalid arguments must remain an error");
        };
        assert!(matches!(error, ToolError::InvalidArguments(message)
            if message == "Invalid SubAgent request or inspection cursor; start a new inspection"));
    }
}
