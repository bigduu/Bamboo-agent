//! A narrow, deterministic lesson about a single JSON code fence. Only the
//! fixed procedure is reusable. Both comparisons borrow the local transcript.

use crate::memory_store::{OutputComparison, ProcedureCorrection};
use serde_json::Value;

fn directive(text: &str) -> String {
    let text = text.trim();
    text.strip_suffix(['.', '。', '!', '！'])
        .unwrap_or(text)
        .to_ascii_lowercase()
}

fn requests_raw_json(line: &str) -> bool {
    matches!(
        line,
        "return raw json only"
            | "no code block, return raw json only"
            | "return json only, no code block"
            | "只返回 json，不要代码块"
            | "只返回json，不要代码块"
            | "只返回原始 json"
            | "只返回原始json"
    )
}

fn json_only(request: &str) -> bool {
    // Allow a labelled input value, but never scan free prose for directives.
    let line = match request.trim().split_once('\n') {
        Some((line, rest)) => {
            let Some(input) = rest
                .strip_prefix("Input:")
                .or_else(|| rest.strip_prefix("输入："))
            else {
                return false;
            };
            if !is_container(input) {
                return false;
            }
            line
        }
        None => request,
    };
    let line = directive(line);
    requests_raw_json(&line)
        || matches!(
            line.as_str(),
            "return json only" | "只返回 json" | "只返回json"
        )
}

fn corrects_fence(correction: &str) -> bool {
    let line = directive(correction);
    requests_raw_json(&line)
        || matches!(
            line.as_str(),
            "no code block" | "no code fences" | "不要代码块"
        )
}

fn is_container(text: &str) -> bool {
    matches!(
        serde_json::from_str(text),
        Ok(Value::Object(_) | Value::Array(_))
    )
}

// Keep non-JSON whitespace invalid, even around the repaired reply.
fn trim_json(text: &str) -> &str {
    text.trim_matches([' ', '\t', '\r', '\n'])
}

fn unfence(reply: &str) -> Option<&str> {
    let (opening, rest) = trim_json(reply).split_once('\n')?;
    let (body, closing) = rest.rsplit_once('\n')?;
    (opening
        .trim_end_matches([' ', '\t', '\r'])
        .eq_ignore_ascii_case("```json")
        && closing == "```")
        .then(|| trim_json(body))
}

/// Identify an explicit format repair only when the JSON bytes are unchanged.
pub fn candidate<'a>(
    request: &'a str,
    original: &'a str,
    correction: &'a str,
    repaired: &'a str,
) -> Option<ProcedureCorrection<'a>> {
    if !json_only(request) || !corrects_fence(correction) {
        return None;
    }
    repaired_payload(original, repaired)
}

// This verifies a change to the payload wrapper only. User intent requires
// either the strict language checks above or a separate human decision.
pub(crate) fn repaired_payload<'a>(
    original: &'a str,
    repaired: &'a str,
) -> Option<ProcedureCorrection<'a>> {
    let expected = unfence(original)?;
    let observed = trim_json(repaired);
    if expected != observed || !is_container(expected) {
        return None;
    }
    Some(ProcedureCorrection {
        title: "Return raw JSON without code fences",
        instruction: "When the user explicitly requests JSON only and the output is an object or array, return it without Markdown code fences. Preserve the JSON content exactly.",
        triggers: vec!["json only".into(), "只返回 json".into(), "只返回json".into()],
        original,
        fix: OutputComparison { expected, observed },
    })
}

/// Score (actual format, format after removing one fence). Empty replies and
/// valid scalars fall outside this lesson. Invalid JSON still counts as wrong.
pub fn replay(request: &str, reply: &str) -> Option<(bool, bool)> {
    if !json_only(request) || reply.trim().is_empty() {
        return None;
    }
    let unwrapped = unfence(reply);
    match serde_json::from_str(unwrapped.unwrap_or(reply)) {
        Ok(Value::Object(_) | Value::Array(_)) => Some((unwrapped.is_none(), true)),
        Ok(_) => None,
        Err(_) => Some((false, false)),
    }
}

#[cfg(test)]
mod tests;
