//! Bounded projection of child-reported content. No reported reference is read.
use bamboo_domain::{ChildContextBinding, Message, MessagePhase, Session};
use serde::{
    de::{self, MapAccess, SeqAccess, Visitor},
    Deserialize, Deserializer, Serialize,
};
use serde_json::{json, Value};
use std::fmt;

pub const MAX_CHILD_RESULT_BYTES: usize = 8192;
/// Raw UTF-8 limit for one explicit read. Ordinary notices keep the smaller budget.
pub const MAX_RECOVERABLE_RESULT_BYTES: usize = 32 * 1024;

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

fn ordinary_completed_child(child: &Session) -> bool {
    child.last_run_status().as_deref() == Some("completed")
        && child.subagent_type().as_deref() != Some("guardian")
        && !super::planner_artifact::uses_artifact_contract(child)
        && !super::named_profile::is_ticket_creator(child)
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
    child: &Session,
    message: &Message,
    observation: Value,
) -> Value {
    let projection = project_child_content(child, message, observation);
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
    let format = match decode_report_with_limit(content, MAX_RECOVERABLE_RESULT_BYTES) {
        Ok(_) => "structured",
        Err("report_malformed") if is_plain_answer(content) => "unstructured",
        Err(reason) => return unavailable_child_result("typed_result", reason),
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
    match decode_report(content) {
        Ok(report) => json!({"view":"typed_result","version":1,"available":true,
            "child_report":report,"host_observation":host_observation}),
        Err("report_malformed") if ordinary_completed_child(child) && is_plain_answer(content) => {
            json!({"view":"typed_result","version":1,"available":true,
                "format":"unstructured","child_text":content,"host_observation":host_observation})
        }
        Err(reason) => unavailable_child_result("typed_result", reason),
    }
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

fn nonblank(value: &str, max: usize) -> bool {
    !value.trim().is_empty() && value.len() <= max
}
fn strings(values: &[String]) -> bool {
    values.len() <= 16 && values.iter().all(|value| nonblank(value, 1024))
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
    let malformed = || "report_malformed";
    let raw = serde_json::from_str::<Unique>(content)
        .map_err(|_| malformed())?
        .0;
    let report: Report = serde_json::from_value(raw.clone()).map_err(|_| malformed())?;
    let value = serde_json::to_value(&report).map_err(|_| malformed())?;
    // Option fields deserialize absent as None; exact shape comparison requires explicit null.
    if value != raw
        || report.version != 1
        || !nonblank(&report.summary, 2048)
        || report.reported_evidence.len() > 16
        || report.reported_verification.len() > 16
        || !strings(&report.proposals)
        || !strings(&report.blockers)
        || !strings(&report.open_decisions)
        || report.reported_evidence.iter().any(|e| {
            !nonblank(&e.description, 1024)
                || e.reference.as_ref().is_some_and(|s| !nonblank(s, 1024))
                || e.sha256.as_ref().is_some_and(|s| !lowercase_sha256(s))
        })
        || report
            .reported_verification
            .iter()
            .any(|v| !nonblank(&v.check, 256) || v.details.len() > 1024)
    {
        return Err(malformed());
    }
    Ok(value)
}

pub(super) fn unique_json(content: &str) -> Result<Value, &'static str> {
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
            assert_eq!(
                project_child_report(&child, content, json!({})),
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
