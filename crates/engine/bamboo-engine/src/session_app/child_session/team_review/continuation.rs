//! A narrowly scoped continuation of an already validated read-only pair.
//! Plain requests, model-authored plans and worker output cannot select a
//! target. The owner comes from the successful launch, the operation from the
//! current human instruction. Executing the call still needs ordinary approval.
use super::{assignments, intent, review_receipt, Review, ReviewReceipt};
use crate::session_app::child_session::delivery::{self, Delivery};
use bamboo_agent_core::tools::ToolSchema;
use bamboo_domain::{FunctionCall, Role, Session, ToolCall};
use regex::Regex;
use serde_json::json;
use std::sync::LazyLock;

static AFTER_BOTH: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"^(?:收到|拿到|等到)(?:两人|双方|两位成员|两名成员)(?:的)?(?:结果|回报|报告)(?:之)?后[，, ]*",
        r"(?:再)?(?:用\s*SubAgent\s*)?(?:指定|交给|让|请)原\s*([A-Za-z0-9_-]+)\s*(?:成员|负责人)",
        r"\s*追加(?:一次)?任务[，, ]*(?:让其|请其)?(?:只读|读取)\s*([A-Za-z0-9_.-]+)(?:[，, ]|$)",
    )).unwrap()
});

/// Require an unconditional instruction tied to the original file's owner.
/// Ambiguous stems, conditional operations and indirect references go through
/// the usual model turn and review guard.
fn delegated(input: &str, initial: &[&str], update: &str) -> Option<()> {
    let [owner, reviewer] = initial else {
        return None;
    };
    let lower = input.to_ascii_lowercase();
    if [
        "等我",
        "等待我",
        "批准",
        "确认",
        "授权后",
        "审批",
        "同意",
        "暂不",
        "暂停",
        "禁止追加",
        "先问",
        "再问",
        "暂缓",
        "条件",
        "不要自动",
        "不得自动",
        "手动",
        "permission",
        "approve",
        "ask me",
        "do not",
        "manual",
        "only if",
        "confirm",
        "unless",
        "pending",
        "before i",
    ]
    .iter()
    .any(|v| lower.contains(v))
    {
        return None;
    }
    let stem = |name: &str| name.split_once('.').map(|p| p.0.to_ascii_lowercase());
    let which = stem(owner)?;
    if stem(reviewer)? == which || stem(update)? == which {
        return None;
    }
    let mut instructions = input
        .split(['。', '！', ';', '；', '\n'])
        .filter_map(|s| AFTER_BOTH.captures(s.trim()));
    let cmd = instructions.next()?;
    (instructions.next().is_none() && &cmd[1] == owner.split_once('.')?.0 && &cmd[2] == update)
        .then_some(())
}

pub(crate) fn host_update(session: &Session, schema: &ToolSchema) -> Option<ToolCall> {
    if session.has_runtime_wait()
        || session.pending_question.is_some()
        || schema.function.name != "SubAgent"
    {
        return None;
    }
    let start = intent::request(session)?;
    let (past, request) = session.messages.split_at(start);
    if past.iter().any(|m| m.role != Role::System) {
        return None;
    }
    let (user, history) = request.split_first()?;
    let last = history.last()?;
    // One attempt per fresh pair. A rejected call, wait, extra tool or
    // interruption must not cause a synthesized retry.
    if last.role != Role::User
        || last.metadata.as_ref()?["runtime_kind"] != "child_completion_resume"
        || history.iter().filter(|m| m.role == Role::User).count() != 2
    {
        return None;
    }
    let review = Review::current(session)?.ok()?;
    let (actor, message) = review.pending_update(session)?;
    let params = &schema.function.parameters;
    if params["properties"]["target"]["enum"] != json!([actor])
        || params["properties"]["message"]["enum"] != json!([message])
        || params["required"] != json!(["target", "message"])
    {
        return None;
    }
    let files = delivery::dispatch_files(session, false)?;
    let changes = delivery::dispatch_files(session, true)?;
    delegated(&user.content, &files, changes.first()?)?;
    let expected = assignments(session, &files, Some(&review.plan))?;
    let mut matched = [false; 2];
    let mut calls = 0;
    for (i, m) in history.iter().enumerate() {
        if m.compressed || m.compression_level != 0 || m.compressed_by_event_id.is_some() {
            return None;
        }
        match m.role {
            Role::Assistant => calls += m.tool_calls.as_ref()?.len(),
            Role::Tool => {
                let ReviewReceipt::Dispatch(task, id, false) = review_receipt(history, i)? else {
                    return None;
                };
                let slot = expected
                    .iter()
                    .position(|s| s.as_str() == Some(task.as_str()))?;
                if matched[slot] || review.steps[slot].actor.as_deref()? != id {
                    return None;
                }
                matched[slot] = true;
            }
            Role::User => {}
            _ => return None,
        }
    }
    if calls != 2 || matched != [true, true] {
        return None;
    }
    // Re-run the transport verifier. The two outcome markers alone do not
    // prove intact frames or unique challenges.
    Delivery::current(session)?;
    Some(ToolCall {
        id: format!("call_{}", uuid::Uuid::new_v4().simple()),
        tool_type: "function".into(),
        function: FunctionCall {
            name: "SubAgent".into(),
            arguments: json!({"target":actor, "message":message}).to_string(),
        },
    })
}
