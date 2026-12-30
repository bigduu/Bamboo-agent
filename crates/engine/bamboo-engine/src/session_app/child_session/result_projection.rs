//! Bounded projection of child-reported content. No reported reference is read.
use bamboo_domain::{ChildContextBinding, Message, MessagePhase, Session};
use serde::{
    de::{self, MapAccess, SeqAccess, Visitor},
    Deserialize, Deserializer, Serialize,
};
use serde_json::{json, Value};
use std::fmt;

pub const MAX_CHILD_RESULT_BYTES: usize = 8192;
pub use bamboo_domain::MAX_RECOVERABLE_RESULT_BYTES;

pub fn unavailable_child_result(view: &str, reason: &str) -> Value {
    json!({"view":view,"version":1,"available":false,"reason":reason})
}

/// Measure the complete serialized wrapper, including JSON escaping.
pub(crate) fn fits_child_result_budget(value: &impl Serialize) -> bool {
    serde_json::to_vec(value).is_ok_and(|bytes| bytes.len() <= MAX_CHILD_RESULT_BYTES)
}

/// Identity fields shared by inspection and sealed completion projection.
/// Callers must validate the parent, binding and their own finality boundary.
pub(crate) fn child_result_identity(
    parent: &Session,
    child: &Session,
    binding: &ChildContextBinding,
    project_id: Option<&str>,
) -> Value {
    json!({"parent_session_id":parent.id,"parent_created_at":parent.created_at,
        "child_session_id":child.id,"child_created_at":child.created_at,
        "root_session_id":child.root_session_id,"spawn_depth":child.spawn_depth,
        "current_project_id":project_id,"assignment_sha256":binding.assignment_sha256,
        "source_contents_match":true,
        "required_source_count":binding.payload.sources.iter().filter(|s|s.required).count(),
        "optional_source_count":binding.payload.sources.iter().filter(|s|!s.required).count()})
}

pub(crate) const SHORT_ANSWER_BYTES: usize = 512;

/// Extra observations on a member's result are limited to live, ordinary
/// direct ownership. This predicate alone grants no transcript access.
pub(crate) fn observable_member(parent: &Session, child: &Session) -> bool {
    child.parent_created_at == Some(parent.created_at)
        && super::owned_tree::edge(
            parent,
            child,
            &parent.root_session_id,
            parent.project_id_meta().as_deref(),
        )
        .is_ok()
        && !parent
            .supervisor_management
            .as_ref()
            .is_some_and(|s| s.classifies_observer(parent, child))
        && super::named_profile::supports_member_report(parent, child)
        && ordinary_result_contract(child)
        && !child
            .metadata
            .contains_key(crate::ticket_runtime::TICKET_DISPATCH_KEY)
        && !child
            .metadata
            .contains_key(bamboo_subagent::proto::WORKFLOW_USAGE_REQUESTED_KEY)
        && !child.metadata.contains_key("lifecycle")
}

pub(crate) fn ordinary_completed_child(child: &Session) -> bool {
    child.last_run_status().as_deref() == Some("completed") && ordinary_result_contract(child)
}

pub(crate) fn ordinary_result_contract(child: &Session) -> bool {
    child.subagent_type().as_deref() != Some("guardian")
        && !super::planner_artifact::uses_artifact_contract(child)
        && !super::named_profile::is_ticket_creator(child)
}

pub(crate) const MAX_READ_RECEIPT_BYTES: usize = 64 * 1024;

/// The caller validates the committed source and parent. The Host can attest
/// to the adjacent Read, never the relevance, freshness or truth of the reply.
fn read_before_answer(
    parent: &Session,
    child: &Session,
    source: &crate::execution::ChildCompletionSource,
) -> Option<String> {
    use bamboo_domain::Role;
    let [.., request, receipt, answer] = child.messages.as_slice() else {
        return None;
    };
    (source.status == "completed"
        && source.error_sha256.is_none()
        && source.child_session_id == child.id
        && source.parent_session_id == parent.id
        && !source.activation_run_id.is_empty()
        && answer.role == Role::Assistant
        && answer.content.len() <= SHORT_ANSWER_BYTES
        && source.result_message_id.as_ref() == Some(&answer.id)
        && plain_child_report_message(answer))
    .then_some(())?;
    read_path(parent, child, request, receipt, &source.activation_run_id)
}

/// Supplement an already verified full receipt only when the immediately
/// preceding single Read was a range of that same file. The range itself
/// never grants a receipt or authorizes a new tool execution.
pub(crate) fn full_read_follows_range(child: &Session) -> bool {
    use bamboo_domain::Role;
    let [.., first, partial, current, _] = child.messages.as_slice() else {
        return false;
    };
    let (Some([range]), Some([full])) =
        (first.tool_calls.as_deref(), current.tool_calls.as_deref())
    else {
        return false;
    };
    if first.role != Role::Assistant
        || partial.role != Role::Tool
        || partial.tool_success != Some(true)
        || partial.tool_call_id.as_deref() != Some(range.id.as_str())
        || range.id.is_empty()
        || range.id == full.id
        || range.function.name != "Read"
        || full.function.name != "Read"
        || range.function.arguments.len() > 16 * 1024
        || full.function.arguments.len() > 16 * 1024
        || !partial
            .metadata
            .as_ref()
            .is_some_and(|m| m["tool_name"] == "Read" && m["success"] == true)
    {
        return false;
    }
    let (Ok(args), Ok(target)) = (
        unique_json(&range.function.arguments),
        unique_json(&full.function.arguments),
    ) else {
        return false;
    };
    args["file_path"].is_string()
        && args["file_path"] == target["file_path"]
        && ["limit", "offset"]
            .iter()
            .any(|&k| args[k].as_u64().is_some_and(|n| n > 0))
}

pub(super) fn read_path(
    parent: &Session,
    child: &Session,
    request: &Message,
    receipt: &Message,
    run: &str,
) -> Option<String> {
    let Some([call]) = request.tool_calls.as_deref() else {
        return None;
    };
    (bamboo_domain::SessionCallerReference::from(parent).is_ordinary_root()
        && !parent.is_project_manager_session())
    .then_some(())?;
    current_read(parent, child, request, run)?;
    successful_read(call, receipt, run)
}

fn current_read(parent: &Session, child: &Session, request: &Message, run: &str) -> Option<()> {
    (!run.is_empty()
        && request.role == bamboo_domain::Role::Assistant
        && intact(request)
        && child.host_run_id() == Some(run)
        && child.host_run_matches_launch()
        && !child.has_runtime_wait()
        && child.last_run_error().is_none()
        && !child.is_child_launch_cancelled(child.child_launch_generation())
        && observable_member(parent, child))
    .then_some(())
}

fn intact(message: &Message) -> bool {
    !message.compressed
        && message.compressed_by_event_id.is_none()
        && message.compression_level == 0
}

fn successful_read(call: &bamboo_domain::ToolCall, receipt: &Message, run: &str) -> Option<String> {
    use super::super::child_completion_coordinator::READ_ACTIVATION;
    use bamboo_domain::Role;
    let meta = receipt.metadata.as_ref()?;
    if call.function.name != "Read" || call.function.arguments.len() > 16 * 1024 {
        return None;
    }
    let mut args = unique_json(&call.function.arguments).ok()?;
    let Value::String(path) = args.get_mut("file_path")?.take() else {
        return None;
    };
    (!call.id.is_empty()
        && !path.trim().is_empty()
        && args["limit"].is_null()
        && (args["offset"].is_null() || args["offset"] == 0)
        && receipt.role == Role::Tool
        && receipt.content.len() <= MAX_READ_RECEIPT_BYTES
        && !receipt.content.trim().is_empty()
        && receipt.content != "[Binary file omitted]"
        && !receipt
            .content
            .lines()
            .any(|line| line.starts_with("[TRUNCATED]"))
        && receipt.content_parts.as_ref().is_none_or(Vec::is_empty)
        && receipt.tool_call_id.as_ref() == Some(&call.id)
        && receipt.tool_success == Some(true)
        && meta["tool_name"] == "Read"
        && meta["success"] == true
        && meta[READ_ACTIVATION] == run
        && intact(receipt))
    .then_some(path)
}

/// The caller supplies the current, parent-matched source from sealed_child_report.
/// Count only an immediately preceding, fully matched batch in the explorer's
/// current assignment. No pathname, file data or validation grant is returned.
pub(in crate::session_app) fn coordinator_read_count(
    parent: &Session,
    child: &Session,
    source: &crate::execution::ChildCompletionSource,
) -> Option<usize> {
    use bamboo_domain::{Role, SessionKind};
    if parent.kind != SessionKind::Child
        || parent.subagent_type().as_deref() != Some("worker")
        || super::named_profile::has_named_profile(parent)
        || child.subagent_type().as_deref() != Some("explorer")
        || parent.root_session_id == bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID
        || [parent, child].into_iter().any(|s| {
            !s.authority_identity.is_ordinary()
                || s.is_project_manager_session()
                || s.metadata.get("spawned_by").map(String::as_str) != Some("SubAgent")
                || s.metadata.contains_key("lifecycle")
                || s.metadata
                    .contains_key(crate::ticket_runtime::TICKET_DISPATCH_KEY)
                || s.metadata
                    .contains_key(bamboo_subagent::proto::WORKFLOW_USAGE_REQUESTED_KEY)
        })
    {
        return None;
    }
    let (answer, history) = child.messages.split_last()?;
    if source.status != "completed"
        || source.error_sha256.is_some()
        || source.result_message_id.as_ref() != Some(&answer.id)
        || answer.role != Role::Assistant
        || answer.content.len() > SHORT_ANSWER_BYTES
        || !plain_child_report_message(answer)
    {
        return None;
    }
    let n = history
        .iter()
        .rev()
        .take(5)
        .take_while(|m| m.role == Role::Tool)
        .count();
    if !(1..=4).contains(&n) {
        return None;
    }
    let (prefix, receipts) = history.split_at(history.len() - n);
    let (request, before) = prefix.split_last()?;
    current_read(parent, child, request, &source.activation_run_id)?;
    let calls = request.tool_calls.as_deref()?;
    if calls.len() != n {
        return None;
    }
    let initial = super::named_profile::default_read_context(parent, child)?;
    let assignment =
        super::terminal_wait::batch_assignment(parent, child, before, || Some(initial))?;
    let mut paths = Vec::with_capacity(n);
    for (i, call) in calls.iter().enumerate() {
        if calls[..i].iter().any(|c| c.id == call.id) {
            return None;
        }
        let receipt = receipts
            .iter()
            .find(|m| m.tool_call_id.as_ref() == Some(&call.id))?;
        let path = successful_read(call, receipt, &source.activation_run_id)?;
        if request.created_at > receipt.created_at
            || receipt.created_at > answer.created_at
            || paths.contains(&path)
            || !mentions_path(&assignment.message, &path)
        {
            return None;
        }
        paths.push(path);
    }
    Some(n)
}

pub(in crate::session_app) const MAX_CONSECUTIVE_READS: usize = 8;

pub(crate) fn mentions_path(assignment: &str, path: &str) -> bool {
    assignment
        .split(|c: char| c.is_whitespace() || "'\"`，、：；。".contains(c))
        .any(|token| token == path)
}

struct ReadSeries<'a> {
    before: &'a [Message],
    // Chronological, bounded by MAX_CONSECUTIVE_READS and MAX_READ_RECEIPT_BYTES.
    reads: Vec<(String, &'a str)>,
    answer: &'a str,
}

impl ReadSeries<'_> {
    /// Only attest to a literal mention of the first path. Match the launch
    /// or admitted follow-up immediately before the series, never the answer.
    /// This does not validate links between files or the member's conclusion.
    fn starts_at_mentioned_path(&self, parent: &Session, child: &Session) -> Option<()> {
        let first = child.messages.get(self.before.len())?;
        let input = self.before.last()?;
        if input.created_at > first.created_at
            || input.content_parts.as_ref().is_some_and(|p| !p.is_empty())
        {
            return None;
        }
        let assignment =
            super::terminal_wait::batch_assignment(parent, child, self.before, || {
                if super::named_profile::has_named_profile(child) {
                    return super::named_profile::default_read_context(parent, child);
                }
                if ChildContextBinding::from_session(child).ok()?.is_some() {
                    return None;
                }
                Some(super::helpers::format_child_assignment(
                    &child.title,
                    child.metadata.get("responsibility")?,
                    &child.subagent_type()?,
                    child.metadata.get("assignment_prompt")?,
                ))
            })?;
        mentions_path(&assignment.message, &self.reads.first()?.0).then_some(())
    }

    /// A lexical witness only. A name can appear in a comment and an answer
    /// can cite a real identifier while getting the corresponding values wrong.
    /// Do not return the tokens, resolve the paths or validate the report.
    fn linked_reads(&self) -> bool {
        fn words(text: &str) -> impl Iterator<Item = &str> {
            text.split(|c: char| !c.is_alphanumeric() && !"_-.\\/".contains(c))
        }

        let [(_, entry), _, ..] = self.reads.as_slice() else {
            return false;
        };
        // Single-line key=value or key: value, optionally followed by
        // colon-delimited fields. Require both the label and first field
        // in the entry result, since unrelated inputs may reuse a value.
        // Bare numbers could match line numbers added by Read.
        let Some((key, rest)) = self.answer.split_once(['=', ':']) else {
            return false;
        };
        let atom =
            |s: &str| !s.is_empty() && s.chars().all(|c| c.is_alphanumeric() || "_-.".contains(c));
        let field = rest.split(':').next().unwrap_or_default().trim();
        let key = key.trim();
        if self.answer.contains(['\n', '\r'])
            || !atom(key)
            || !rest.split(':').all(|v| atom(v.trim()))
            || key == field
            || ![key, field].iter().all(|&term| {
                term.chars().any(char::is_alphabetic) && words(entry).any(|word| word == term)
            })
        {
            return false;
        }
        // For each adjacent pair, require a literal sibling filename, or
        // the exact module stem when the two files have the same suffix.
        self.reads.windows(2).all(|pair| {
            let (from, text) = &pair[0];
            let to = &pair[1].0;
            let (Some((dir, previous)), Some((next_dir, name))) =
                (from.rsplit_once(['/', '\\']), to.rsplit_once(['/', '\\']))
            else {
                return false;
            };
            let Some((stem, extension)) = name.rsplit_once('.') else {
                return false;
            };
            // A numeric stem alone can be a line number added by Read.
            let allow_stem = stem.chars().any(char::is_alphabetic)
                && previous
                    .rsplit_once('.')
                    .is_some_and(|(_, ext)| ext == extension);
            dir == next_dir
                && !stem.is_empty()
                && !extension.is_empty()
                && ![key, field].contains(&stem)
                && ![key, field].contains(&name)
                && words(text).any(|token| token == name || (allow_stem && token == stem))
        })
    }
}

/// The last Read was already checked by read_before_answer. A consecutive
/// series attests only to calls in this run, never coverage or correctness.
/// Keep the single-Read receipt if any adjacent pair is ambiguous.
fn consecutive_reads<'a>(child: &'a Session, run: &str, last_path: &str) -> Option<ReadSeries<'a>> {
    let [history @ .., request, receipt, answer] = child.messages.as_slice() else {
        return None;
    };
    if !history
        .last()
        .is_some_and(|m| m.role == bamboo_domain::Role::Tool)
    {
        return None;
    }
    if request.created_at > receipt.created_at || receipt.created_at > answer.created_at {
        return None;
    }
    let mut ids = vec![receipt.tool_call_id.as_deref()?];
    let mut reads = vec![(last_path.to_owned(), receipt.content.as_str())];
    let mut next = request.created_at;
    let mut before = history;
    while let [rest @ .., call, result] = before {
        if result.role != bamboo_domain::Role::Tool {
            break;
        }
        let [tool] = call.tool_calls.as_deref()? else {
            return None;
        };
        if ids.len() >= MAX_CONSECUTIVE_READS
            || call.role != bamboo_domain::Role::Assistant
            || !intact(call)
            || call.created_at > result.created_at
            || result.created_at > next
            || ids.contains(&tool.id.as_str())
        {
            return None;
        }
        let path = successful_read(tool, result, run)?;
        if reads.iter().any(|(p, _)| *p == path) {
            return None;
        }
        reads.push((path, &result.content));
        ids.push(&tool.id);
        next = call.created_at;
        before = rest;
    }
    reads.reverse();
    (reads.len() > 1).then_some(ReadSeries {
        before,
        reads,
        answer: &answer.content,
    })
}

/// Only Host facts are emitted here. The ordinal counts every sibling call
/// in the dispatch, in model order. It carries neither arguments nor paths.
pub(crate) fn read_observation(
    parent: &Session,
    child: &Session,
    source: &crate::execution::ChildCompletionSource,
    remaining: usize,
) -> Option<Value> {
    let path = read_before_answer(parent, child, source)?;
    let mut evidence = json!({"read_succeeded":true});
    if remaining == 0
        && matches!(
            child.subagent_type().as_deref(),
            Some("worker" | "explorer")
        )
    {
        if let Some(series) = consecutive_reads(child, &source.activation_run_id, &path) {
            evidence["consecutive_reads"] = json!(series.reads.len());
            if series.starts_at_mentioned_path(parent, child).is_some() {
                evidence["first_path_mentioned"] = json!(true);
                if series.linked_reads() {
                    evidence["linked_reads"] = json!(true);
                }
            }
        }
    }
    if let Some(assignment) = super::terminal_wait::read_assignment(parent, child) {
        if super::delivery::Report::validated_reply(parent, child, &assignment.message, &path) {
            evidence["report_validated"] = json!(true);
        }
        if let Some((index, total)) = assignment.position {
            evidence["call_in_batch"] = json!(index);
            evidence["batch_size"] = json!(total);
        }
        // Only a literal mention. Do not resolve, open or return either path.
        if assignment
            .message
            .split(|c: char| c.is_whitespace() || ['\'', '"', '`'].contains(&c))
            .any(|word| word == path)
        {
            evidence["path_in_assignment"] = json!(true);
        }
    }
    Some(evidence)
}

/// A short label, count or boolean may also be a valid JSON scalar. Keep
/// its original bytes as unstructured, untrusted text only with a current
/// Read receipt. Never rescue null, containers or a malformed report.
fn scalar_read_reply(parent: &Session, child: &Session, message: &Message) -> bool {
    use crate::execution::ChildCompletionSource;
    if message.content.len() > SHORT_ANSWER_BYTES {
        return false;
    }
    let scalar = match serde_json::from_str::<Value>(&message.content) {
        Ok(Value::Number(_) | Value::Bool(_)) => true,
        Ok(Value::String(s)) => {
            !s.trim().is_empty() && !s.trim_start().starts_with(['{', '[', '`'])
        }
        _ => false,
    };
    scalar
        && ChildCompletionSource::from_committed_session(child).is_some_and(|source| {
            source.matches_parent(child, parent)
                && child.messages.last() == Some(message)
                && read_before_answer(parent, child, &source).is_some()
        })
}

/// A cursor identifies one final answer. It grants no access. Every read
/// repeats parent, binding, project and finality checks against the store.
fn recovery_cursor(child: &Session, message: &Message, identity: &Value) -> String {
    use crate::runtime::execution::ChildCompletionSource;
    use sha2::{Digest, Sha256};
    let key = (
        "child-result-v1",
        &identity["parent_session_id"],
        &identity["parent_created_at"],
        &identity["current_project_id"],
        &identity["assignment_sha256"],
        &child.id,
        child.created_at,
        &message.id,
        &message.content,
        ChildCompletionSource::replay_record_fingerprint(child),
    );
    hex::encode(Sha256::digest(
        serde_json::to_vec(&key).expect("result cursor serializes"),
    ))
}

/// Attach only host observations. Hash the original UTF-8 bytes, before
/// decoding JSON, extracting excerpts or escaping the provider message.
fn with_result_identity(mut result: Value, child: &Session, message: &Message) -> Value {
    use sha2::{Digest, Sha256};
    if result["available"] == true {
        result["result_sha256"] = json!(hex::encode(Sha256::digest(message.content.as_bytes())));
        result["child_status"] = json!(child.last_run_status());
    }
    result
}

pub(crate) fn project_child_message(
    parent: &Session,
    child: &Session,
    message: &Message,
    observation: Value,
) -> Value {
    let projection = if scalar_read_reply(parent, child, message) {
        unstructured_reply(&message.content, observation)
    } else {
        project_child_content(child, message, observation)
    };
    with_result_identity(projection, child, message)
}

fn project_child_content(child: &Session, message: &Message, observation: Value) -> Value {
    let content = message.content.as_str();
    if content.len() <= MAX_CHILD_RESULT_BYTES {
        return project_child_report(child, content, observation);
    }
    if content.len() > MAX_RECOVERABLE_RESULT_BYTES || !ordinary_completed_child(child) {
        return unavailable_child_result("typed_result", "result_budget_exceeded");
    }
    let format = match parse_report(content) {
        Ok(_) => "structured",
        Err(_) if is_plain_answer(content) => "unstructured",
        Err(problem) => return problem.projection(),
    };
    // Keep space for the completion seal, provider wrapper, envelope and
    // repeated JSON escaping. The outer serialized checks remain authoritative.
    const EDGE: usize = 192;
    let end = content.floor_char_boundary(EDGE);
    let start = content.ceil_char_boundary(content.len() - EDGE);
    let query =
        json!({"view":"full_result","cursor":recovery_cursor(child, message, &observation)});
    json!({"view":"typed_result","version":1,"available":true,"format":format,
        "truncated":true,"total_bytes":content.len(),
        "kept_ranges":[[0,end],[start,content.len()]],
        "head":&content[..end],"tail":&content[start..],
        "inspect":{"intent":"inspect","target":child.id,"message":query.to_string()},
        "host_observation":observation})
}

pub(super) fn recover_child_message(
    child: &Session,
    message: &Message,
    observation: &Value,
    cursor: &str,
) -> Value {
    let content = message.content.as_str();
    if content.len() <= MAX_CHILD_RESULT_BYTES
        || content.len() > MAX_RECOVERABLE_RESULT_BYTES
        || !ordinary_completed_child(child)
        || recovery_cursor(child, message, observation) != cursor
    {
        return unavailable_child_result("full_result", "stale_result_selector");
    }
    let result = json!({"view":"full_result","version":1,"available":true,"text":content,
        "content_utf8_bytes":content.len(),"truncated":false});
    with_result_identity(result, child, message)
}

/// Only a validated structured report can populate child_report. A completed
/// ordinary Child can also deliver its exact prose as a separate, opaque field.
/// Callers still bound the serialized provider message or tool result.
fn project_child_report(child: &Session, content: &str, host_observation: Value) -> Value {
    match parse_report(content) {
        Ok(report) => json!({"view":"typed_result","version":1,"available":true,
            "child_report":report,"host_observation":host_observation}),
        Err(_) if ordinary_completed_child(child) && is_plain_answer(content) => {
            unstructured_reply(content, host_observation)
        }
        Err(problem) => problem.projection(),
    }
}

fn unstructured_reply(content: &str, host_observation: Value) -> Value {
    json!({"view":"typed_result","version":1,"available":true,
        "format":"unstructured","child_text":content,"host_observation":host_observation})
}

fn is_plain_answer(content: &str) -> bool {
    let text = content.trim();
    // Keep broken report objects and fenced JSON on the strict error path.
    // Never extract a structured report from a substring of a Child answer.
    !text.is_empty()
        && !text.starts_with(['{', '['])
        && !text.starts_with("```")
        && serde_json::from_str::<de::IgnoredAny>(text).is_err()
}

pub(crate) fn plain_child_report_message(message: &Message) -> bool {
    message.phase != Some(MessagePhase::Commentary)
        && message.tool_calls.as_ref().is_none_or(Vec::is_empty)
        && message.content_parts.as_ref().is_none_or(Vec::is_empty)
        && !message.content.trim().is_empty()
        && !message.compressed
        && message.compressed_by_event_id.is_none()
        && message.compression_level == 0
        && !message.content.starts_with("[post-compaction-recovery]")
}

pub(super) fn lowercase_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Report {
    version: u32,
    outcome: Outcome,
    summary: String,
    reported_evidence: Vec<Evidence>,
    reported_verification: Vec<Verification>,
    proposals: Vec<String>,
    blockers: Vec<String>,
    open_decisions: Vec<String>,
}
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Outcome {
    Completed,
    Partial,
    Blocked,
    Failed,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Evidence {
    description: String,
    reference: Option<String>,
    sha256: Option<String>,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Verification {
    check: String,
    reported_status: VerificationStatus,
    details: String,
}
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum VerificationStatus {
    Passed,
    Failed,
    NotRun,
    Unknown,
}

// Only schema vocabulary can cross the Child boundary. Serde errors may
// include arbitrary keys, enum variants or input text.
#[derive(Debug, Serialize)]
struct ReportProblem {
    field: &'static str,
    expected: &'static str,
    observed: &'static str,
}

fn problem(field: &'static str, expected: &'static str, observed: &'static str) -> ReportProblem {
    ReportProblem {
        field,
        expected,
        observed,
    }
}

impl ReportProblem {
    fn projection(self) -> Value {
        let mut result = unavailable_child_result("typed_result", "report_malformed");
        result["diagnostic"] = json!(self);
        result
    }
}

fn kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

// Consult the shape only after strict deserialization or its round trip
// failed. This never grants admission, even for future schema extensions.
fn shape_problem(raw: &Value) -> ReportProblem {
    fn check(
        raw: &Value,
        container: &'static str,
        fields: &[(&'static str, &'static str)],
    ) -> Result<(), ReportProblem> {
        let Some(object) = raw.as_object() else {
            return Err(problem(container, "object", kind(raw)));
        };
        for &(field, expected) in fields {
            let key = field.rsplit('.').next().unwrap();
            let Some(value) = object.get(key) else {
                return Err(problem(field, expected, "missing"));
            };
            let valid = match field {
                "version" => u32::deserialize(value).is_ok(),
                "outcome" => value.is_string() && Outcome::deserialize(value).is_ok(),
                "reported_verification.reported_status" => {
                    value.is_string() && VerificationStatus::deserialize(value).is_ok()
                }
                "reported_evidence.reference" | "reported_evidence.sha256" => {
                    value.is_string() || value.is_null()
                }
                _ => kind(value) == expected,
            };
            if !valid {
                let observed = if (value.is_string()
                    && matches!(field, "outcome" | "reported_verification.reported_status"))
                    || (field == "version" && value.is_number())
                {
                    "invalid_value"
                } else {
                    kind(value)
                };
                return Err(problem(field, expected, observed));
            }
        }
        if object.len() > fields.len() {
            return Err(problem(container, "only declared fields", "unknown_field"));
        }
        Ok(())
    }
    fn locate(raw: &Value) -> Result<(), ReportProblem> {
        check(
            raw,
            "report",
            &[
                ("version", "integer 1"),
                ("outcome", "completed, partial, blocked or failed"),
                ("summary", "string"),
                ("reported_evidence", "array"),
                ("reported_verification", "array"),
                ("proposals", "array"),
                ("blockers", "array"),
                ("open_decisions", "array"),
            ],
        )?;
        for entry in raw["reported_evidence"].as_array().unwrap() {
            check(
                entry,
                "reported_evidence",
                &[
                    ("reported_evidence.description", "string"),
                    ("reported_evidence.reference", "string or null"),
                    ("reported_evidence.sha256", "string or null"),
                ],
            )?;
        }
        for entry in raw["reported_verification"].as_array().unwrap() {
            check(
                entry,
                "reported_verification",
                &[
                    ("reported_verification.check", "string"),
                    (
                        "reported_verification.reported_status",
                        "passed, failed, not_run or unknown",
                    ),
                    ("reported_verification.details", "string"),
                ],
            )?;
        }
        for field in ["proposals", "blockers", "open_decisions"] {
            if let Some(bad) = raw[field]
                .as_array()
                .unwrap()
                .iter()
                .find(|v| !v.is_string())
            {
                return Err(problem(field, "string entries", kind(bad)));
            }
        }
        Ok(())
    }
    locate(raw)
        .err()
        .unwrap_or_else(|| problem("report", "version 1 schema", "invalid_shape"))
}

/// Duplicate detection must precede Value's map construction, including nested maps.
struct Unique(Value);
impl<'de> Deserialize<'de> for Unique {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct UniqueVisitor;
        impl<'de> Visitor<'de> for UniqueVisitor {
            type Value = Unique;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("unique JSON members")
            }
            fn visit_bool<E: de::Error>(self, v: bool) -> Result<Unique, E> {
                Ok(Unique(v.into()))
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Unique, E> {
                Ok(Unique(v.into()))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Unique, E> {
                Ok(Unique(v.into()))
            }
            fn visit_f64<E: de::Error>(self, v: f64) -> Result<Unique, E> {
                Ok(Unique(json!(v)))
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Unique, E> {
                Ok(Unique(v.into()))
            }
            fn visit_string<E: de::Error>(self, v: String) -> Result<Unique, E> {
                Ok(Unique(v.into()))
            }
            fn visit_unit<E: de::Error>(self) -> Result<Unique, E> {
                Ok(Unique(Value::Null))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<Unique, A::Error> {
                let mut values = Vec::new();
                while let Some(Unique(value)) = a.next_element()? {
                    values.push(value);
                }
                Ok(Unique(Value::Array(values)))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> Result<Unique, A::Error> {
                let mut values = serde_json::Map::new();
                while let Some(key) = a.next_key::<String>()? {
                    if values.contains_key(&key) {
                        return Err(de::Error::custom("duplicate member"));
                    }
                    values.insert(key, a.next_value::<Unique>()?.0);
                }
                Ok(Unique(Value::Object(values)))
            }
        }
        deserializer.deserialize_any(UniqueVisitor)
    }
}

#[cfg(test)]
pub(crate) fn decode_report(content: &str) -> Result<Value, &'static str> {
    decode_report_with_limit(content, MAX_CHILD_RESULT_BYTES)
}

/// The strict shape is shared; only a trusted runtime caller selects its
/// storage budget. Compact provider delivery keeps its original 8 KiB cap.
pub(super) fn decode_report_with_limit(
    content: &str,
    max_bytes: usize,
) -> Result<Value, &'static str> {
    if content.len() > max_bytes {
        return Err("result_budget_exceeded");
    }
    parse_report(content).map_err(|_| "report_malformed")
}

/// Callers enforce their own byte ceiling before parsing.
fn parse_report(content: &str) -> Result<Value, ReportProblem> {
    let Unique(raw) = serde_json::from_str::<Unique>(content).map_err(|error| {
        // Duplicate detection is the only data error emitted by Unique.
        if error.is_data() {
            problem("report", "unique JSON keys", "duplicate_key")
        } else {
            problem("report", "valid JSON object", "invalid_json")
        }
    })?;
    let report: Report = serde_json::from_value(raw.clone()).map_err(|_| shape_problem(&raw))?;
    // Option fields deserialize absent as None; exact shape comparison requires explicit null.
    let value = serde_json::to_value(&report).map_err(|_| shape_problem(&raw))?;
    if value != raw {
        return Err(shape_problem(&raw));
    }
    if report.version != 1 {
        return Err(problem("version", "integer 1", "unsupported_version"));
    }
    fn text(field: &'static str, value: &str, max: usize) -> Result<(), ReportProblem> {
        if value.trim().is_empty() {
            return Err(problem(field, "nonblank string", "blank"));
        }
        if value.len() > max {
            let expected = match max {
                256 => "at most 256 UTF-8 bytes",
                2048 => "at most 2048 UTF-8 bytes",
                _ => "at most 1024 UTF-8 bytes",
            };
            return Err(problem(field, expected, "too_long"));
        }
        Ok(())
    }
    fn count(field: &'static str, count: usize) -> Result<(), ReportProblem> {
        if count > 16 {
            return Err(problem(field, "at most 16 entries", "too_many_entries"));
        }
        Ok(())
    }
    text("summary", &report.summary, 2048)?;
    count("reported_evidence", report.reported_evidence.len())?;
    count("reported_verification", report.reported_verification.len())?;
    for (field, values) in [
        ("proposals", report.proposals),
        ("blockers", report.blockers),
        ("open_decisions", report.open_decisions),
    ] {
        count(field, values.len())?;
        for value in values {
            text(field, &value, 1024)?;
        }
    }
    for entry in report.reported_evidence {
        text("reported_evidence.description", &entry.description, 1024)?;
        if let Some(reference) = entry.reference {
            text("reported_evidence.reference", &reference, 1024)?;
        }
        if entry.sha256.is_some_and(|s| !lowercase_sha256(&s)) {
            return Err(problem(
                "reported_evidence.sha256",
                "64 lowercase hex digits or null",
                "invalid_format",
            ));
        }
    }
    for entry in report.reported_verification {
        text("reported_verification.check", &entry.check, 256)?;
        if entry.details.len() > 1024 {
            return Err(problem(
                "reported_verification.details",
                "at most 1024 UTF-8 bytes",
                "too_long",
            ));
        }
    }
    Ok(value)
}

pub(crate) fn unique_json(content: &str) -> Result<Value, &'static str> {
    serde_json::from_str::<Unique>(content)
        .map(|value| value.0)
        .map_err(|_| "report_malformed")
}

#[cfg(test)]
mod tests {
    use super::*;
    fn report() -> Value {
        json!({"version":1,"outcome":"blocked","summary":"quoted \"claim\" \\ 🪷\n",
            "reported_evidence":[{"description":"reported only","reference":"/never/open/this","sha256":null}],
            "reported_verification":[{"check":"test","reported_status":"not_run","details":""}],
            "proposals":[],"blockers":["Need an answer"],"open_decisions":[]})
    }
    #[test]
    fn strict_child_report_requires_every_member_and_explicit_null() {
        let value = report();
        assert_eq!(decode_report(&value.to_string()).unwrap(), value);
        for key in value.as_object().unwrap().keys() {
            let mut bad = value.clone();
            bad.as_object_mut().unwrap().remove(key);
            assert!(decode_report(&bad.to_string()).is_err(), "{key}");
        }
        for key in ["description", "reference", "sha256"] {
            let mut bad = value.clone();
            bad["reported_evidence"][0]
                .as_object_mut()
                .unwrap()
                .remove(key);
            assert!(decode_report(&bad.to_string()).is_err(), "{key}");
        }
        for key in ["check", "reported_status", "details"] {
            let mut bad = value.clone();
            bad["reported_verification"][0]
                .as_object_mut()
                .unwrap()
                .remove(key);
            assert!(decode_report(&bad.to_string()).is_err(), "{key}");
        }
        for (path, bad_value) in [
            ("version", json!(2)),
            ("version", json!(1.0)),
            ("outcome", json!("success")),
            ("summary", json!(null)),
            ("summary", json!("  ")),
            ("summary", json!("x".repeat(2049))),
            ("proposals", json!([""])),
            ("proposals", json!(vec!["a"; 17])),
            ("blockers", json!([3])),
            ("open_decisions", json!(["x".repeat(1025)])),
        ] {
            let mut bad = value.clone();
            bad[path] = bad_value;
            assert!(decode_report(&bad.to_string()).is_err(), "{path}");
        }
    }
    #[test]
    fn report_problems_use_schema_names_and_bounded_observations() {
        for (key, bad, observed) in [
            ("outcome", json!("UNTRUSTED"), "invalid_value"),
            ("version", json!(2), "unsupported_version"),
            ("version", json!("1"), "string"),
            ("summary", json!("  "), "blank"),
            ("proposals", json!(["🪷".repeat(257)]), "too_long"),
            ("blockers", json!(vec!["a"; 17]), "too_many_entries"),
            ("open_decisions", json!([false]), "boolean"),
            ("reported_evidence", json!(["UNTRUSTED"]), "string"),
            ("reported_verification", json!("UNTRUSTED"), "string"),
        ] {
            let mut value = report();
            value[key] = bad;
            let problem = parse_report(&value.to_string()).unwrap_err();
            assert_eq!((problem.field, problem.observed), (key, observed));
            assert!(!problem.projection().to_string().contains("UNTRUSTED"));
        }
        let mut value = report();
        value["reported_verification"][0]["reported_status"] = json!("UNTRUSTED");
        assert_eq!(
            parse_report(&value.to_string()).unwrap_err().field,
            "reported_verification.reported_status"
        );
        value["reported_evidence"][0]
            .as_object_mut()
            .unwrap()
            .remove("reference");
        let problem = parse_report(&value.to_string()).unwrap_err();
        assert_eq!(
            (problem.field, problem.observed),
            ("reported_evidence.reference", "missing")
        );
        let nested = r#"{"reported_evidence":[{"UNTRUSTED":null,"UNTRUSTED":1}]}"#;
        assert_eq!(parse_report(nested).unwrap_err().observed, "duplicate_key");
    }

    #[test]
    fn plain_answers_cannot_replace_invalid_reports_or_specialized_results() {
        let mut child = Session::new_child("child", "parent", "model", "Worker");
        child.set_last_run_status("completed");
        for content in [
            r#"{"version":1,"version":1}"#,
            r#"{"version":1,"verified":true}"#,
            "{broken",
            "[1,2]",
            "null",
            "   ",
        ] {
            let mut value = project_child_report(&child, content, json!({}));
            assert!(value
                .as_object_mut()
                .unwrap()
                .remove("diagnostic")
                .is_some());
            assert_eq!(
                value,
                unavailable_child_result("typed_result", "report_malformed")
            );
        }
        let prose = "Work complete";
        for status in ["error", "cancelled", "timeout", "skipped"] {
            child.set_last_run_status(status);
            assert_eq!(
                project_child_report(&child, prose, json!({}))["available"],
                false
            );
        }
        child.set_last_run_status("completed");
        child.set_subagent_type("guardian");
        assert_eq!(
            project_child_report(&child, prose, json!({}))["available"],
            false
        );
        child.set_subagent_type("planner");
        use super::super::planner_artifact::{CONTRACT_KEY, CONTRACT_VERSION};
        child
            .metadata
            .insert(CONTRACT_KEY.into(), CONTRACT_VERSION.into());
        assert_eq!(
            project_child_report(&child, prose, json!({}))["available"],
            false
        );
    }

    #[test]
    fn strict_child_report_rejects_duplicates_unknowns_and_extraction() {
        let text = report().to_string();
        for bad in [
            format!("{text} {{}}"),
            format!("```json\n{text}\n```"),
            format!("prose {text}"),
            text.replacen("\"version\":1", "\"version\":1,\"version\":1", 1),
            text.replacen("\"reference\":", "\"reference\":null,\"reference\":", 1),
            text.replacen("\"check\":", "\"check\":\"x\",\"check\":", 1),
            text.replacen("\"version\":1", "\"version\":1,\"verified\":true", 1),
            text.replacen(
                "\"description\":",
                "\"host_proof\":true,\"description\":",
                1,
            ),
            text.replacen("\"check\":", "\"run_id\":1,\"check\":", 1),
        ] {
            assert_eq!(decode_report(&bad).unwrap_err(), "report_malformed");
        }
        for (field, bad) in [
            ("reference", json!("")),
            ("reference", json!(7)),
            ("sha256", json!("A".repeat(64))),
            ("description", json!("x".repeat(1025))),
        ] {
            let mut value = report();
            value["reported_evidence"][0][field] = bad;
            assert!(decode_report(&value.to_string()).is_err());
        }
        for (field, bad) in [
            ("check", json!("x".repeat(257))),
            ("reported_status", json!("verified")),
            ("details", json!("x".repeat(1025))),
        ] {
            let mut value = report();
            value["reported_verification"][0][field] = bad;
            assert!(decode_report(&value.to_string()).is_err());
        }
        let escaped = text.replace('🪷', "\\ud83e\\udeb7");
        assert_eq!(decode_report(&escaped).unwrap(), report());
        assert_eq!(
            decode_report(&format!("{}{}", " ".repeat(8192), text)).unwrap_err(),
            "result_budget_exceeded"
        );
    }
}
