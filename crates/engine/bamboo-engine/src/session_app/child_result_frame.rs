//! Detect interrupted Child result frames before building the provider prompt.

// The parent can receive a syntactically plausible prefix, even a valid
// number. Put recovery instructions before the untrusted JSON. This is a
// presentation cue only, never evidence of authenticity or authorization.
pub(crate) const RESULT_GUARD: &str = " If the END_RESULT line is missing after this JSON, discard the fragment and call SubAgent once with intent=inspect, target=this child's ID, message=result.";
pub(crate) const RESULT_END: &str = "\n\nEND_RESULT";
// Protect the framed evidence even though a budget gap is never a complete
// final response. The marker is only a display guard, not a Read receipt.
pub(crate) const BUDGET_EVIDENCE_KEY: &str = "child_budget_evidence";

/// A partial number can look valid. Withhold the entire fragment and point
/// to the existing read-only retrieval path. The caller checks Host metadata.
/// A complete footer indicates framing only. Never infer trust from it.
pub(crate) fn clipped_result_notice(content: &str, actor: &str) -> Option<String> {
    let (header, body) = content.split_once("\n\n")?;
    if !header.ends_with(RESULT_GUARD)
        || body.lines().any(|line| line == RESULT_END.trim())
        || actor.is_empty()
        || actor.len() > 256
        || !actor
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        || !header
            .strip_prefix("Runtime notification: child session `")?
            .strip_prefix(actor)?
            .starts_with("` finished with status ")
    {
        return None;
    }
    Some(format!(
        "Runtime notification: child session `{actor}` result was cut off. Discard the fragment. If the full result is still missing, call SubAgent once with intent=inspect, target={actor}, message=result."
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clipped_result_notice_withholds_partial_numbers_and_preserves_complete_results() {
        let prefix = format!("Runtime notification: child session `a-1` finished with status `completed`.{RESULT_GUARD}\n\n");
        for label in ["", "Child typed result:\n"] {
            let clip = format!("{prefix}{label}{{emoji: 🍉, value: 21");
            let result = clipped_result_notice(&clip, "a-1").unwrap();
            assert!(!result.contains("21"));
            assert!(result.contains("target=a-1, message=result"));
            assert!(clipped_result_notice(&clip, "a-10").is_none());
            assert!(clipped_result_notice(&clip, "").is_none());
            assert!(
                clipped_result_notice(&format!("{clip}4}}{RESULT_END}\n\ncombine"), "a-1")
                    .is_none()
            );
            assert!(clipped_result_notice(&result, "a-1").is_none());
        }
        assert!(clipped_result_notice("plain user content", "a-1").is_none());
    }
}
